// kvstore_improved.cpp
// Improved KVStore: LRU + WAL + background fsync flusher + persisted counters + verbose replay + case-insensitive REPL
// Build: g++ -std=c++17 -O2 kvstore_improved.cpp -o kvstore -pthread

#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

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
#include <nlohmann/json.hpp> // optional: but we'll avoid external; use simple text format

using namespace std;
using steady_ms = chrono::milliseconds;

// ---------- minimal JSON-like stat snapshot helper (no external libs) ----------
static bool write_stats_snapshot(const string &path,
                                 uint64_t puts, uint64_t dels, uint64_t hits, uint64_t misses, uint64_t evictions) {
    ofstream of(path, ios::trunc);
    if(!of) return false;
    // simple text form: key=value per line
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

// ---------- helpers for robust read/write ----------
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
        if (r == 0) return false; // EOF
        off += (size_t)r;
    }
    return true;
}

// ---------- KVStore ----------
class KVStore {
public:
    KVStore(const string &wal_path, size_t max_entries = 10000, int flush_ms = 200, bool verbose=false)
        : wal_path_(wal_path), max_entries_(max_entries),
          flush_interval_ms_(flush_ms), verbose_(verbose),
          wal_fd_(-1), shutdown_flag_(false)
    {
        // load persisted counters if present
        read_stats_snapshot("stats.snapshot", puts_, dels_, hits_, misses_, evictions_);
        // replay WAL (this will increment counters for replayed ops)
        replay_wal();
        // open WAL for append
        wal_fd_ = ::open(wal_path_.c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
        if (wal_fd_ < 0) {
            cerr << "Warning: cannot open WAL '" << wal_path_ << "' errno=" << errno << "\n";
        }
        // start flusher thread if flush_interval_ms_ > 0 and wal_fd_ valid
        if (wal_fd_ >= 0 && flush_interval_ms_ > 0) {
            flusher_thread_ = thread(&KVStore::wal_flusher, this);
        }
    }

    ~KVStore() {
        shutdown_flag_ = true;
        if (flusher_thread_.joinable()) flusher_thread_.join();
        if (wal_fd_ >= 0) ::close(wal_fd_);
    }

    // put: write wal record (append) then update map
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
        // move to front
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
        // build snapshot of stats + items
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
        // text dump for demo: key\tvalue\n
        for (auto &kv: map_) {
            string line = kv.first + '\t' + kv.second.value + '\n';
            if (!write_all(fd, line.data(), line.size())) { ::close(fd); return false; }
        }
        ::fsync(fd);
        ::close(fd);
        return true;
    }

    // flush WAL now (force fsync) - used during shutdown
    void flush_wal_now() {
        lock_guard<mutex> lg(wal_fd_mu_);
        if (wal_fd_ >= 0) ::fsync(wal_fd_);
    }

    // persist counters (stats) to file - called on graceful shutdown
    void persist_counters() {
        write_stats_snapshot("stats.snapshot", puts_, dels_, hits_, misses_, evictions_);
    }

private:
    struct Entry { string value; list<string>::iterator it; };
    unordered_map<string, Entry> map_;
    list<string> lru_;
    size_t max_entries_;

    // counters
    uint64_t puts_ = 0;
    uint64_t dels_ = 0;
    uint64_t hits_ = 0;
    uint64_t misses_ = 0;
    uint64_t evictions_ = 0;

    // WAL
    string wal_path_;
    int wal_fd_;
    mutex wal_fd_mu_;
    int flush_interval_ms_;
    thread flusher_thread_;
    atomic<bool> shutdown_flag_;
    bool verbose_;

    // concurrency
    mutex mu_;

    // WAL record: same as earlier: op(1) + klen(4) + vlen(4 maybe) + key + value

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
        // DO NOT fsync here; background flusher will fsync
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

    // flusher thread: periodically fsync wal_fd_
    void wal_flusher() {
        while(!shutdown_flag_) {
            this_thread::sleep_for(chrono::milliseconds(max(1, flush_interval_ms_)));
            lock_guard<mutex> lg(wal_fd_mu_);
            if (wal_fd_ >= 0) ::fsync(wal_fd_);
        }
        // one final fsync before exit
        lock_guard<mutex> lg(wal_fd_mu_);
        if (wal_fd_ >= 0) ::fsync(wal_fd_);
    }

    // replay WAL and increment counters for replayed ops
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
                // replay (no wal write)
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

    // internal helpers (no wal touches)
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

// ---------- global graceful shutdown via SIGINT handling ----------
static atomic<bool> global_shutdown{false};
static KVStore *g_store = nullptr;

static void sigint_handler(int) {
    global_shutdown = true;
    if (g_store) {
        g_store->flush_wal_now();
        g_store->persist_counters();
    }
    // allow program to exit; REPL will check flag
}

// ---------- main / REPL ----------
int main(int argc, char **argv) {
    string wal = "kvstore.wal";
    size_t max_entries = 10000;
    int flush_ms = 200;
    bool verbose = false;
    for (int i=1;i<argc;i++){
        string a = argv[i];
        if (a=="--wal" && i+1<argc) wal = argv[++i];
        else if (a=="--max" && i+1<argc) max_entries = stoul(argv[++i]);
        else if (a=="--flush-ms" && i+1<argc) flush_ms = stoi(argv[++i]);
        else if (a=="--verbose") verbose = true;
        else if (a=="--help") {
            cout << "Usage: " << argv[0] << " [--wal PATH] [--max N] [--flush-ms MS] [--verbose]\n"; return 0;
        }
    }

    cout << "KVStore starting. WAL: " << wal << ", max_entries=" << max_entries
         << ", flush-ms=" << flush_ms << (verbose ? ", verbose" : "") << "\n";

    // set up signal handler for graceful snapshotting
    signal(SIGINT, sigint_handler);
    signal(SIGTERM, sigint_handler);

    KVStore store(wal, max_entries, flush_ms, verbose);
    g_store = &store;

    cout << "Commands: PUT <key> <value> | GET <key> | DEL <key> | STATS | SAVE <path> | EXIT\n";

    string line;
    while(!global_shutdown) {
        cout << "> " << flush;
        if (!getline(cin, line)) break;
        line = trim(line);
        if (line.empty()) continue;

        // parse command token (case-insensitive)
        string copy = line;
        // get first token
        istringstream iss(line);
        string cmd; iss >> cmd;
        string cmdu = to_upper(cmd);

        if (cmdu == "EXIT" || cmdu == "QUIT") {
            // persist counters & flush
            store.flush_wal_now();
            store.persist_counters();
            break;
        } else if (cmdu == "PUT") {
            string key;
            if (!(iss >> key)) { cout << "ERROR: PUT requires key and value\n"; continue; }
            // find position of key in original trimmed line to capture value including spaces
            size_t pos = copy.find(key);
            if (pos == string::npos) { cout << "ERROR parsing key\n"; continue; }
            size_t valpos = pos + key.size();
            if (valpos < copy.size() && copy[valpos] == ' ') ++valpos;
            string value = "";
            if (valpos < copy.size()) value = copy.substr(valpos);
            store.put(key, value);
            cout << "OK\n";
        } else if (cmdu == "GET") {
            string key;
            if (!(iss >> key)) { cout << "ERROR: GET requires key\n"; continue; }
            string val;
            if (store.get(key, val)) cout << val << "\n";
            else cout << "NOT FOUND\n";
        } else if (cmdu == "DEL") {
            string key; if (!(iss >> key)) { cout << "ERROR: DEL requires key\n"; continue; }
            if (store.del(key)) cout << "OK\n"; else cout << "NOT FOUND\n";
        } else if (cmdu == "STATS") {
            cout << store.stats() << "\n";
        } else if (cmdu == "SAVE") {
            string path; if (!(iss >> path)) { cout << "ERROR: SAVE requires path\n"; continue; }
            if (store.save_snapshot(path)) cout << "SAVED\n"; else cout << "SAVE FAILED\n";
        } else {
            cout << "Unknown command\n";
        }
    }

    // final flush + persist if not already done
    store.flush_wal_now();
    store.persist_counters();
    cout << "Exiting cleanly\n";
    return 0;
}
