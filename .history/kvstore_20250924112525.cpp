// kvstore_putmulti.cpp  (save as kvstore.cpp)
// Build: g++ -std=c++17 -O2 kvstore.cpp -o kvstore -pthread
// Run: ./kvstore --wal ./my.kv.wal --max 5000 --flush-ms 200 --port 12345 --verbose
//
// New feature: PUTMULTI <key>
//   - After sending that line, send multiple lines that form the value.
//   - Terminate the multi-line value with a single line containing: END
// Works in both the local REPL and TCP client threads.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <csignal>
#include <cstring>
#include <fstream>
#include <iostream>
#include <list>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <chrono>

using namespace std;

// ---------- simple stats snapshot helpers ----------
static bool write_stats_snapshot(const string &path,
                                 uint64_t puts, uint64_t dels, uint64_t hits, uint64_t misses, uint64_t evictions) {
    ofstream of(path, ios::trunc);
    if(!of) return false;
    of << "puts=" << puts << "\n";
    of << "dels=" << dels << "\n";
    of << "hits=" << hits << "\n";
    of << "misses=" << misses << "\n";
    of << "evictions=" << evictions << "\n";
    of.close();
    return true;
}
static bool read_stats_snapshot(const string &path,
                                uint64_t &puts, uint64_t &dels, uint64_t &hits, uint64_t &misses, uint64_t &evictions) {
    puts = dels = hits = misses = evictions = 0;
    ifstream in(path);
    if(!in) return false;
    string line;
    while(getline(in, line)) {
        auto p = line.find('=');
        if(p==string::npos) continue;
        string k = line.substr(0,p);
        string v = line.substr(p+1);
        uint64_t val = 0;
        try { val = stoull(v); } catch(...) { val = 0; }
        if(k=="puts") puts = val;
        else if(k=="dels") dels = val;
        else if(k=="hits") hits = val;
        else if(k=="misses") misses = val;
        else if(k=="evictions") evictions = val;
    }
    return true;
}

// ---------- robust I/O ----------
static bool write_all(int fd, const void *buf, size_t n) {
    const char *p = (const char*)buf;
    size_t off = 0;
    while (off < n) {
        ssize_t w = ::write(fd, p + off, n - off);
        if (w <= 0) {
            if (errno == EINTR) continue;
            return false;
        }
        off += (size_t)w;
    }
    return true;
}
static bool read_all(int fd, void *buf, size_t n) {
    char *p = (char*)buf;
    size_t off = 0;
    while (off < n) {
        ssize_t r = ::read(fd, p + off, n - off);
        if (r < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (r == 0) return false;
        off += (size_t)r;
    }
    return true;
}

// ---------- KVStore core ----------
class KVStore {
public:
    KVStore(const string &wal_path, size_t max_entries = 10000, int flush_ms = 200, bool verbose=false)
        : wal_path_(wal_path), max_entries_(max_entries),
          flush_interval_ms_(flush_ms), verbose_(verbose),
          wal_fd_(-1), shutdown_flag_(false)
    {
        read_stats_snapshot("stats.snapshot", puts_, dels_, hits_, misses_, evictions_);
        replay_wal();
        wal_fd_ = ::open(wal_path_.c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
        if (wal_fd_ < 0) {
            cerr << "Warning: cannot open WAL '" << wal_path_ << "' errno=" << errno << "\n";
        }
        if (wal_fd_ >= 0 && flush_interval_ms_ > 0) {
            flusher_thread_ = thread(&KVStore::wal_flusher, this);
        }
    }

    ~KVStore() {
        shutdown_flag_ = true;
        if (flusher_thread_.joinable()) flusher_thread_.join();
        if (wal_fd_ >= 0) ::close(wal_fd_);
    }

    bool put(const string &key, const string &value) {
        lock_guard<mutex> lg(mu_);
        if (!wal_write_put_no_fsync(key, value)) {
            cerr << "Warning: WAL append failed on PUT\n";
        }
        do_put_nolog(key, value);
        ++puts_;
        return true;
    }

    bool get(const string &key, string &out) {
        lock_guard<mutex> lg(mu_);
        auto it = map_.find(key);
        if (it == map_.end()) { ++misses_; return false; }
        lru_.erase(it->second.it);
        lru_.push_front(key);
        it->second.it = lru_.begin();
        out = it->second.value;
        ++hits_;
        return true;
    }

    bool del(const string &key) {
        lock_guard<mutex> lg(mu_);
        if (!wal_write_del_no_fsync(key)) {
            cerr << "Warning: WAL append failed on DEL\n";
        }
        bool existed = do_del_nolog(key);
        ++dels_;
        return existed;
    }

    string stats() {
        lock_guard<mutex> lg(mu_);
        ostringstream oss;
        oss << "keys=" << map_.size()
            << ", puts=" << puts_ << ", dels=" << dels_
            << ", hits=" << hits_ << ", misses=" << misses_
            << ", evictions=" << evictions_;
        return oss.str();
    }

    bool save_snapshot(const string &path) {
        lock_guard<mutex> lg(mu_);
        int fd = ::open(path.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
        if (fd < 0) return false;
        for (auto &kv: map_) {
            string line = kv.first + '\t' + kv.second.value + '\n';
            if (!write_all(fd, line.data(), line.size())) { ::close(fd); return false; }
        }
        ::fsync(fd);
        ::close(fd);
        return true;
    }

    void flush_wal_now() {
        lock_guard<mutex> lg(wal_fd_mu_);
        if (wal_fd_ >= 0) ::fsync(wal_fd_);
    }

    void persist_counters() {
        write_stats_snapshot("stats.snapshot", puts_, dels_, hits_, misses_, evictions_);
    }

private:
    struct Entry { string value; list<string>::iterator it; };
    unordered_map<string, Entry> map_;
    list<string> lru_;
    size_t max_entries_;

    uint64_t puts_ = 0;
    uint64_t dels_ = 0;
    uint64_t hits_ = 0;
    uint64_t misses_ = 0;
    uint64_t evictions_ = 0;

    string wal_path_;
    int wal_fd_;
    mutex wal_fd_mu_;
    int flush_interval_ms_;
    thread flusher_thread_;
    atomic<bool> shutdown_flag_;
    bool verbose_;

    mutex mu_;

    bool wal_write_put_no_fsync(const string &key, const string &value) {
        lock_guard<mutex> lg(wal_fd_mu_);
        if (wal_fd_ < 0) return false;
        uint8_t op = 'P';
        uint32_t klen = (uint32_t)key.size();
        uint32_t vlen = (uint32_t)value.size();
        uint32_t nk = htonl(klen);
        uint32_t nv = htonl(vlen);
        if (!write_all(wal_fd_, &op, 1)) return false;
        if (!write_all(wal_fd_, &nk, 4)) return false;
        if (!write_all(wal_fd_, &nv, 4)) return false;
        if (klen && !write_all(wal_fd_, key.data(), klen)) return false;
        if (vlen && !write_all(wal_fd_, value.data(), vlen)) return false;
        return true;
    }
    bool wal_write_del_no_fsync(const string &key) {
        lock_guard<mutex> lg(wal_fd_mu_);
        if (wal_fd_ < 0) return false;
        uint8_t op = 'D';
        uint32_t klen = (uint32_t)key.size();
        uint32_t nk = htonl(klen);
        if (!write_all(wal_fd_, &op, 1)) return false;
        if (!write_all(wal_fd_, &nk, 4)) return false;
        if (klen && !write_all(wal_fd_, key.data(), klen)) return false;
        return true;
    }

    void wal_flusher() {
        while(!shutdown_flag_) {
            this_thread::sleep_for(chrono::milliseconds(max(1, flush_interval_ms_)));
            lock_guard<mutex> lg(wal_fd_mu_);
            if (wal_fd_ >= 0) ::fsync(wal_fd_);
        }
        lock_guard<mutex> lg(wal_fd_mu_);
        if (wal_fd_ >= 0) ::fsync(wal_fd_);
    }

    void replay_wal() {
        int fd = ::open(wal_path_.c_str(), O_RDONLY);
        if (fd < 0) {
            if (verbose_) cerr << "No WAL found at " << wal_path_ << " (starting fresh)\n";
            return;
        }
        if (verbose_) cerr << "Replaying WAL: " << wal_path_ << "\n";
        while (true) {
            uint8_t op;
            if (!read_all(fd, &op, 1)) break;
            if (op == 'P') {
                uint32_t nk, nv;
                if (!read_all(fd, &nk, 4)) { cerr << "WAL truncated (nk)\n"; break; }
                if (!read_all(fd, &nv, 4)) { cerr << "WAL truncated (nv)\n"; break; }
                uint32_t klen = ntohl(nk);
                uint32_t vlen = ntohl(nv);
                string key; key.resize(klen);
                if (klen && !read_all(fd, &key[0], klen)) { cerr << "WAL truncated (key)\n"; break; }
                string val; val.resize(vlen);
                if (vlen && !read_all(fd, &val[0], vlen)) { cerr << "WAL truncated (val)\n"; break; }
                {
                    lock_guard<mutex> lg(mu_);
                    do_put_nolog(key, val);
                    ++puts_;
                }
                if (verbose_) cerr << "Replayed PUT key=" << key << "\n";
            } else if (op == 'D') {
                uint32_t nk;
                if (!read_all(fd, &nk, 4)) { cerr << "WAL truncated (D nk)\n"; break; }
                uint32_t klen = ntohl(nk);
                string key; key.resize(klen);
                if (klen && !read_all(fd, &key[0], klen)) { cerr << "WAL truncated (D key)\n"; break; }
                {
                    lock_guard<mutex> lg(mu_);
                    do_del_nolog(key);
                    ++dels_;
                }
                if (verbose_) cerr << "Replayed DEL key=" << key << "\n";
            } else {
                cerr << "WAL: unknown op '" << op << "'; stopping replay\n";
                break;
            }
        }
        ::close(fd);
        if (verbose_) cerr << "WAL replay complete\n";
    }

    void do_put_nolog(const string &key, const string &value) {
        auto it = map_.find(key);
        if (it != map_.end()) {
            it->second.value = value;
            lru_.erase(it->second.it);
            lru_.push_front(key);
            it->second.it = lru_.begin();
        } else {
            lru_.push_front(key);
            map_[key] = Entry{value, lru_.begin()};
            if (map_.size() > max_entries_) evict_one_nolog();
        }
    }
    bool do_del_nolog(const string &key) {
        auto it = map_.find(key);
        if (it == map_.end()) return false;
        lru_.erase(it->second.it);
        map_.erase(it);
        return true;
    }
    void evict_one_nolog() {
        if (lru_.empty()) return;
        string key = lru_.back();
        lru_.pop_back();
        auto it = map_.find(key);
        if (it != map_.end()) map_.erase(it);
        ++evictions_;
    }
};

// ---------- utilities ----------
static inline string trim(const string &s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    if (a==string::npos) return "";
    size_t b = s.find_last_not_of(" \t\r\n");
    return s.substr(a, b-a+1);
}
static inline string to_upper(string s){ for(auto &c:s) c = toupper((unsigned char)c); return s; }

// ---------- Global shutdown / pointers ----------
static atomic<bool> global_shutdown{false};
static KVStore *g_store = nullptr;

// ---------- TCP server helpers ----------
static int make_listen_socket(int port, int backlog=16) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return -1;
    int one = 1;
    setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = INADDR_ANY;
    if (bind(sock, (sockaddr*)&addr, sizeof(addr)) < 0) { close(sock); return -1; }
    if (listen(sock, backlog) < 0) { close(sock); return -1; }
    return sock;
}

// client handler: supports PUTMULTI <key> ... END
void client_thread_fn(int client_fd, KVStore *store) {
    auto send_line = [&](const string &s){
        string out = s + "\n";
        write_all(client_fd, out.data(), out.size());
    };
    send_line("Welcome to KVStore. Commands: PUT <key> <value> | PUTMULTI <key> (multi-line until END) | GET <key> | DEL <key> | STATS | SAVE <path> | EXIT");
    string buf;
    const int BUFSZ = 4096;
    vector<char> rbuf(BUFSZ);
    while (true) {
        ssize_t n = recv(client_fd, rbuf.data(), BUFSZ-1, 0);
        if (n <= 0) break;
        rbuf[n] = 0;
        buf.append(rbuf.data(), (size_t)n);
        while (true) {
            auto pos = buf.find('\n');
            if (pos == string::npos) break;
            string line = buf.substr(0, pos);
            buf.erase(0, pos+1);
            line = trim(line);
            if (line.empty()) continue;
            istringstream iss(line);
            string cmd; iss >> cmd;
            string cmdu = to_upper(cmd);
            if (cmdu == "EXIT" || cmdu == "QUIT") {
                send_line("BYE");
                close(client_fd);
                return;
            } else if (cmdu == "PUT") {
                string key;
                if (!(iss >> key)) { send_line("ERROR: PUT needs key and value"); continue; }
                size_t p = line.find(key);
                if (p == string::npos) { send_line("ERROR parsing key"); continue; }
                size_t valpos = p + key.size();
                if (valpos < line.size() && line[valpos] == ' ') ++valpos;
                string value = "";
                if (valpos < line.size()) value = line.substr(valpos);
                store->put(key, value);
                send_line("OK");
            } else if (cmdu == "PUTMULTI") {
                string key;
                if (!(iss >> key)) { send_line("ERROR: PUTMULTI needs key"); continue; }
                // accumulate lines until a single line "END"
                string value;
                bool got_end = false;
                // First, if there are already lines buffered in 'buf' (input after the command), process them:
                while (true) {
                    auto p2 = buf.find('\n');
                    if (p2 == string::npos) break;
                    string nxt = buf.substr(0, p2);
                    buf.erase(0, p2+1);
                    nxt = trim(nxt);
                    if (nxt == "END") { got_end = true; break; }
                    value.append(nxt);
                    value.push_back('\n');
                }
                // If END not yet found, keep reading from socket until END
                while (!got_end) {
                    ssize_t m = recv(client_fd, rbuf.data(), BUFSZ-1, 0);
                    if (m <= 0) { break; }
                    rbuf[m] = 0;
                    string chunk(rbuf.data(), (size_t)m);
                    buf.append(chunk);
                    while (true) {
                        auto p3 = buf.find('\n');
                        if (p3 == string::npos) break;
                        string nxt = buf.substr(0, p3);
                        buf.erase(0, p3+1);
                        nxt = trim(nxt);
                        if (nxt == "END") { got_end = true; break; }
                        value.append(nxt);
                        value.push_back('\n');
                    }
                }
                if (!got_end) {
                    send_line("ERROR: PUTMULTI terminated unexpectedly");
                    continue;
                }
                // remove trailing newline if present
                if (!value.empty() && value.back() == '\n') value.pop_back();
                store->put(key, value);
                send_line("OK");
            } else if (cmdu == "GET") {
                string key; if (!(iss >> key)) { send_line("ERROR: GET needs key"); continue; }
                string value;
                if (store->get(key, value)) send_line(value); else send_line("NOT FOUND");
            } else if (cmdu == "DEL") {
                string key; if (!(iss >> key)) { send_line("ERROR: DEL needs key"); continue; }
                if (store->del(key)) send_line("OK"); else send_line("NOT FOUND");
            } else if (cmdu == "STATS") {
                send_line(store->stats());
            } else if (cmdu == "SAVE") {
                string path; if (!(iss >> path)) { send_line("ERROR: SAVE needs path"); continue; }
                if (store->save_snapshot(path)) send_line("SAVED"); else send_line("SAVE FAILED");
            } else {
                send_line("ERROR: Unknown command");
            }
        }
    }
    close(client_fd);
}

// Server acceptor thread
void tcp_acceptor(int port, KVStore *store, atomic<bool> &stop_flag) {
    int listen_fd = make_listen_socket(port);
    if (listen_fd < 0) {
        cerr << "Failed to create listen socket on port " << port << "\n";
        return;
    }
    cerr << "TCP server listening on port " << port << "\n";
    vector<thread> clients;
    while (!stop_flag) {
        sockaddr_in cli_addr;
        socklen_t clen = sizeof(cli_addr);
        int fd = accept(listen_fd, (sockaddr*)&cli_addr, &clen);
        if (fd < 0) {
            if (errno == EINTR) continue;
            break;
        }
        clients.emplace_back(client_thread_fn, fd, store);
        clients.back().detach();
    }
    close(listen_fd);
}

// ---------- main ----------
int main(int argc, char **argv) {
    string wal = "kvstore.wal";
    size_t max_entries = 10000;
    int flush_ms = 200;
    bool verbose = false;
    int port = 0;
    for (int i=1;i<argc;i++){
        string a = argv[i];
        if (a=="--wal" && i+1<argc) wal = argv[++i];
        else if (a=="--max" && i+1<argc) max_entries = stoul(argv[++i]);
        else if (a=="--flush-ms" && i+1<argc) flush_ms = stoi(argv[++i]);
        else if (a=="--verbose") verbose = true;
        else if (a=="--port" && i+1<argc) port = stoi(argv[++i]);
        else if (a=="--help") { cout << "Usage: " << argv[0] << " [--wal PATH] [--max N] [--flush-ms MS] [--port P] [--verbose]\n"; return 0; }
    }

    cout << "KVStore starting. WAL: " << wal << ", max_entries=" << max_entries
         << ", flush-ms=" << flush_ms << (verbose ? ", verbose" : "") << (port? ", tcp-port="+to_string(port): "") << "\n";

    KVStore store(wal, max_entries, flush_ms, verbose);
    g_store = &store;

    atomic<bool> stop_tcp{false};
    thread acceptor;
    if (port > 0) {
        acceptor = thread(tcp_acceptor, port, &store, std::ref(stop_tcp));
    }

    cout << "Local REPL: type commands here. To use TCP, connect via: telnet localhost " << (port? to_string(port): "N/A") << "\n";
    cout << "Commands: PUT <key> <value> | PUTMULTI <key> (multi-line until END) | GET <key> | DEL <key> | STATS | SAVE <path> | EXIT\n";

    string line;
    while (true) {
        cout << "> " << flush;
        if (!getline(cin, line)) break;
        string trimmed = trim(line);
        if (trimmed.empty()) continue;
        istringstream iss(trimmed);
        string cmd; iss >> cmd;
        string cmdu = to_upper(cmd);

        if (cmdu == "EXIT" || cmdu == "QUIT") {
            if (port>0) { stop_tcp = true; close(0); }
            store.flush_wal_now();
            store.persist_counters();
            break;
        } else if (cmdu == "PUT") {
            string key; if (!(iss >> key)) { cout << "ERROR: PUT needs key and value\n"; continue; }
            size_t p = trimmed.find(key);
            if (p==string::npos) { cout << "ERROR parsing key\n"; continue; }
            size_t valpos = p + key.size();
            if (valpos < trimmed.size() && trimmed[valpos] == ' ') ++valpos;
            string value = "";
            if (valpos < trimmed.size()) value = trimmed.substr(valpos);
            store.put(key, value);
            cout << "OK\n";
        } else if (cmdu == "PUTMULTI") {
            string key; if (!(iss >> key)) { cout << "ERROR: PUTMULTI needs key\n"; continue; }
            cout << "Enter multi-line value. End with a line containing only: END\n";
            string vline;
            string accum;
            while (true) {
                if(!getline(cin, vline)) break;
                string t = trim(vline);
                if (t == "END") break;
                accum += vline;
                accum.push_back('\n');
            }
            if (!accum.empty() && accum.back() == '\n') accum.pop_back();
            store.put(key, accum);
            cout << "OK\n";
        } else if (cmdu == "GET") {
            string key; if (!(iss >> key)) { cout << "ERROR: GET needs key\n"; continue; }
            string v; if (store.get(key, v)) cout << v << "\n"; else cout << "NOT FOUND\n";
        } else if (cmdu == "DEL") {
            string key; if (!(iss >> key)) { cout << "ERROR: DEL needs key\n"; continue; }
            if (store.del(key)) cout << "OK\n"; else cout << "NOT FOUND\n";
        } else if (cmdu == "STATS") {
            cout << store.stats() << "\n";
        } else if (cmdu == "SAVE") {
            string path; if (!(iss >> path)) { cout << "ERROR: SAVE needs path\n"; continue; }
            if (store.save_snapshot(path)) cout << "SAVED\n"; else cout << "SAVE FAILED\n";
        } else {
            cout << "Unknown command\n";
        }
    }

    if (port>0) {
        stop_tcp = true;
        if (acceptor.joinable()) acceptor.join();
    }
    store.flush_wal_now();
    store.persist_counters();
    cout << "Exiting cleanly\n";
    return 0;
}
