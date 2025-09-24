// kvstore.cpp
// MVP: In-memory KV store with LRU + WAL persistence + CLI
// Target: Linux / POSIX
// Build: g++ -std=c++17 -O2 kvstore.cpp -o kvstore

#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <list>
#include <mutex>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

using namespace std;

// -------------------- helpers for full read/write --------------------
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

// -------------------- KVStore class --------------------
class KVStore {
public:
    KVStore(const string &wal_path, size_t max_entries = 10000)
        : wal_path_(wal_path), max_entries_(max_entries),
          hits_(0), misses_(0), puts_(0), dels_(0), evictions_(0), wal_fd_(-1) 
    {
        replay_wal();
        // open WAL for append writes
        wal_fd_ = ::open(wal_path_.c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
        if (wal_fd_ < 0) {
            cerr << "Warning: cannot open WAL for append (" << wal_path_ << ") errno=" << errno << "\n";
        }
    }

    ~KVStore() {
        if (wal_fd_ >= 0) ::close(wal_fd_);
    }

    // PUT (writes to WAL, updates LRU)
    bool put(const string &key, const string &value) {
        lock_guard<mutex> lg(mu_);
        if (!wal_write_put(key, value)) {
            cerr << "Warning: WAL write failed for PUT\n";
            // proceed anyway (best-effort)
        }
        do_put_nolog(key, value);
        ++puts_;
        return true;
    }

    // GET
    bool get(const string &key, string &out) {
        lock_guard<mutex> lg(mu_);
        auto it = map_.find(key);
        if (it == map_.end()) {
            ++misses_;
            return false;
        }
        // move to front (most recently used)
        lru_.erase(it->second.it);
        lru_.push_front(key);
        it->second.it = lru_.begin();
        out = it->second.value;
        ++hits_;
        return true;
    }

    // DEL
    bool del(const string &key) {
        lock_guard<mutex> lg(mu_);
        if (!wal_write_del(key)) {
            cerr << "Warning: WAL write failed for DEL\n";
        }
        auto it = map_.find(key);
        if (it == map_.end()) {
            ++dels_; // attempted deletes are counted
            return false;
        }
        lru_.erase(it->second.it);
        map_.erase(it);
        ++dels_;
        return true;
    }

    // STATS summary
    string stats() {
        lock_guard<mutex> lg(mu_);
        size_t key_count = map_.size();
        off_t wal_size = -1;
        if (wal_fd_ >= 0) {
            wal_size = lseek(wal_fd_, 0, SEEK_END);
            if (wal_size == (off_t)-1) wal_size = -1;
        }
        ostringstream oss;
        oss << "keys=" << key_count
            << ", puts=" << puts_
            << ", dels=" << dels_
            << ", hits=" << hits_
            << ", misses=" << misses_
            << ", evictions=" << evictions_
            << ", wal_bytes=" << (wal_size>=0 ? to_string((long long)wal_size) : string("N/A"));
        return oss.str();
    }

    // Save snapshot (simple full dump) - optional convenience (not used by replay)
    bool save_snapshot(const string &path) {
        lock_guard<mutex> lg(mu_);
        int fd = ::open(path.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
        if (fd < 0) return false;
        // simple text dump: key_len key value_len value per record (human readable)
        for (auto &kv : map_) {
            string line = kv.first + '\t' + kv.second.value + '\n';
            if (!write_all(fd, line.data(), line.size())) {
                ::close(fd);
                return false;
            }
        }
        ::fsync(fd);
        ::close(fd);
        return true;
    }

private:
    struct Entry {
        string value;
        list<string>::iterator it;
    };

    unordered_map<string, Entry> map_;
    list<string> lru_;
    size_t max_entries_;

    // stats
    atomic<uint64_t> hits_, misses_, puts_, dels_, evictions_;

    // WAL
    string wal_path_;
    int wal_fd_;

    // concurrency guard for store (single threaded CLI still uses this guard)
    mutex mu_;

    // WAL record format (binary):
    // 1 byte op: 'P' or 'D'
    // 4 bytes key_len (network order)
    // 4 bytes val_len (network order) [val_len only for PUT]
    // key bytes
    // value bytes (only for PUT)

    bool wal_write_put(const string &key, const string &value) {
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
        ::fsync(wal_fd_); // ensure durability for MVP (acceptable for demo; can batch later)
        return true;
    }
    bool wal_write_del(const string &key) {
        if (wal_fd_ < 0) return false;
        uint8_t op = 'D';
        uint32_t klen = (uint32_t)key.size();
        uint32_t nk = htonl(klen);
        if (!write_all(wal_fd_, &op, 1)) return false;
        if (!write_all(wal_fd_, &nk, 4)) return false;
        if (klen && !write_all(wal_fd_, key.data(), klen)) return false;
        ::fsync(wal_fd_);
        return true;
    }

    // replay WAL: open read-only and walk records
    void replay_wal() {
        int fd = ::open(wal_path_.c_str(), O_RDONLY);
        if (fd < 0) {
            // no WAL yet
            return;
        }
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
                // replay: put without writing WAL
                do_put_nolog(key, val);
            } else if (op == 'D') {
                uint32_t nk;
                if (!read_all(fd, &nk, 4)) { cerr << "WAL truncated (D nk)\n"; break; }
                uint32_t klen = ntohl(nk);
                string key; key.resize(klen);
                if (klen && !read_all(fd, &key[0], klen)) { cerr << "WAL truncated (D key)\n"; break; }
                do_del_nolog(key);
            } else {
                cerr << "WAL: unknown op '" << op << "'; stopping replay\n";
                break;
            }
        }
        ::close(fd);
    }

    // internal helpers that do not touch WAL
    void do_put_nolog(const string &key, const string &value) {
        auto it = map_.find(key);
        if (it != map_.end()) {
            // update & move to front
            it->second.value = value;
            lru_.erase(it->second.it);
            lru_.push_front(key);
            it->second.it = lru_.begin();
        } else {
            // insert
            lru_.push_front(key);
            map_[key] = Entry{value, lru_.begin()};
            // maybe evict
            if (map_.size() > max_entries_) {
                evict_one_nolog();
            }
        }
    }
    void do_del_nolog(const string &key) {
        auto it = map_.find(key);
        if (it == map_.end()) return;
        lru_.erase(it->second.it);
        map_.erase(it);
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

// -------------------- CLI --------------------
static inline string trim(const string &s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    if (a==string::npos) return "";
    size_t b = s.find_last_not_of(" \t\r\n");
    return s.substr(a, b-a+1);
}

int main(int argc, char **argv) {
    string wal_path = "kvstore.wal";
    size_t max_entries = 10000;

    for (int i=1;i<argc;i++){
        string a = argv[i];
        if (a=="--wal" && i+1<argc) wal_path = argv[++i];
        else if (a=="--max" && i+1<argc) max_entries = stoul(argv[++i]);
        else if (a=="--help") {
            cout << "Usage: " << argv[0] << " [--wal PATH] [--max NUM]\n";
            return 0;
        }
    }

    cout << "KVStore starting. WAL: " << wal_path << ", max_entries=" << max_entries << "\n";
    KVStore store(wal_path, max_entries);

    // REPL
    string line;
    cout << "Commands: PUT <key> <value> | GET <key> | DEL <key> | STATS | SAVE <path> | EXIT\n";
    while (true) {
        cout << "> " << flush;
        if (!std::getline(cin, line)) break;
        line = trim(line);
        if (line.empty()) continue;
        // parse first token
        istringstream iss(line);
        string cmd; iss >> cmd;
        if (cmd == "EXIT" || cmd == "QUIT") {
            cout << "Exiting...\n";
            break;
        } else if (cmd == "PUT") {
            string key;
            if (!(iss >> key)) {
                cout << "ERROR: PUT requires key and value\n";
                continue;
            }
            // value = rest of line after key
            size_t pos = line.find(key);
            if (pos == string::npos) {
                cout << "ERROR: parsing key\n";
                continue;
            }
            size_t valpos = pos + key.size();
            // skip a space if present
            if (valpos < line.size() && line[valpos] == ' ') ++valpos;
            string value = "";
            if (valpos < line.size()) value = line.substr(valpos);
            store.put(key, value);
            cout << "OK\n";
        } else if (cmd == "GET") {
            string key; if (!(iss >> key)) { cout << "ERROR: GET requires key\n"; continue; }
            string value;
            if (store.get(key, value)) cout << value << "\n";
            else cout << "NOT FOUND\n";
        } else if (cmd == "DEL") {
            string key; if (!(iss >> key)) { cout << "ERROR: DEL requires key\n"; continue; }
            if (store.del(key)) cout << "OK\n"; else cout << "NOT FOUND\n";
        } else if (cmd == "STATS") {
            cout << store.stats() << "\n";
        } else if (cmd == "SAVE") {
            string path; if (!(iss >> path)) { cout << "ERROR: SAVE requires path\n"; continue; }
            if (store.save_snapshot(path)) cout << "SAVED\n"; else cout << "SAVE FAILED\n";
        } else {
            cout << "Unknown command\n";
        }
    }

    return 0;
}
