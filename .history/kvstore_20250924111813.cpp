// kvstore_tcp.cpp (save as kvstore.cpp to replace previous file)
// Build: g++ -std=c++17 -O2 kvstore.cpp -o kvstore -pthread
// Run: ./kvstore --wal ./my.kv.wal --max 5000 --flush-ms 200 --port 12345 --verbose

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

// ---------- KVStore core (same as improved) ----------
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

