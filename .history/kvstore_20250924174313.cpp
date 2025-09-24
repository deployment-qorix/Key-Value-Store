#include "kvstore.h"
#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <iostream>
#include <chrono>
#include <sstream>

static uint64_t now_ms() { /* ... full function ... */ }
static bool read_all(int fd, void *buf, size_t n) { /* ... full function ... */ }
static bool write_all(int fd, const void *buf, size_t n) { /* ... full function ... */ }
static inline string trim(const string &s) { /* ... full function ... */ }
static inline string to_upper(string s){ /* ... full function ... */ }

KVStore::KVStore(/*...constructor...*/) { /*...*/ }
KVStore::~KVStore() { /*...*/ }
bool KVStore::is_key_expired(const Entry& entry) { /* ... */ }
bool KVStore::put(const string &key, const string &value) { /* ... */ }
bool KVStore::get(const string &key, string &out) { /* ... */ }
bool KVStore::del(const string &key) { /* ... */ }
optional<int64_t> KVStore::incr(const string &key) { /* ... */ }
optional<int64_t> KVStore::decr(const string &key) { /* ... */ }
optional<size_t> KVStore::append(const string &key, const string &value) { /* ... */ }
bool KVStore::expire(const string &key, int seconds) { /* ... */ }
int64_t KVStore::ttl(const string &key) { /* ... */ }
vector<string> KVStore::execute_transaction(const vector<string>& commands) { /* ... */ }
bool KVStore::check_auth(const string& pass) { /* ... */ }
bool KVStore::exists(const string& key) { /* ... */ }

optional<size_t> KVStore::strlen(const string& key) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    if (it == map_.end() || is_key_expired(it->second)) { return nullopt; }
    return it->second.value.length();
}

optional<string> KVStore::getset(const string& key, const string& value) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    optional<string> old_value;
    if (it != map_.end() && !is_key_expired(it->second)) {
        old_value = it->second.value;
    }
    wal_write_put_no_fsync(key, value);
    do_put_nolog(key, value);
    map_.at(key).expires_at_ms = 0;
    puts_++;
    return old_value;
}

bool KVStore::rename(const string& old_key, const string& new_key) {
    lock_guard<mutex> lg(mu_);
    if (old_key == new_key) return true;
    auto it_old = map_.find(old_key);
    if (it_old == map_.end() || is_key_expired(it_old->second)) {
        return false;
    }
    string value = it_old->second.value;
    uint64_t expires_at_ms = it_old->second.expires_at_ms;
    wal_write_del_no_fsync(old_key);
    do_del_nolog(old_key);
    dels_++;
    wal_write_put_no_fsync(new_key, value);
    do_put_nolog(new_key, value);
    map_.at(new_key).expires_at_ms = expires_at_ms;
    puts_++;
    return true;
}

// ... (rest of kvstore.cpp file) ...

string KVStore::stats() {
    lock_guard<mutex> lg(mu_);
    ostringstream oss;
    oss << "keys=" << map_.size()
        << ", puts=" << puts_.load() << ", dels=" << dels_.load()
        << ", hits=" << hits_.load() << ", misses=" << misses_.load()
        << ", evictions=" << evictions_.load();
    return oss.str();
}

bool KVStore::save_snapshot_text(const string &path) {
    lock_guard<mutex> lg(mu_);
    ofstream of(path, ios::trunc);
    if (!of) return false;
    for (auto &kv : map_) {
        of << kv.first << '\t' << kv.second.value << '\n';
    }
    return of.good();
}

void KVStore::flush_wal_now() {
    lock_guard<mutex> lg(wal_fd_mu_);
    if (wal_fd_ >= 0) ::fsync(wal_fd_);
}

bool KVStore::perform_compaction() {
    if (verbose_) cerr << "[" << now_ms() << "] Starting compaction...\n";
    unordered_map<string, string> snapshot_copy;
    {
        lock_guard<mutex> lg(mu_);
        snapshot_copy.reserve(map_.size());
        for (auto &kv : map_) snapshot_copy.emplace(kv.first, kv.second.value);
    }
    string tmp = snapshot_path_ + ".tmp";
    int sfd = ::open(tmp.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (sfd < 0) {
        cerr << "Compaction: failed to open tmp snapshot file: " << strerror(errno) << "\n";
        return false;
    }
    for (auto &kv : snapshot_copy) {
        uint32_t klen = kv.first.size(), vlen = kv.second.size();
        uint32_t nk = htonl(klen), nv = htonl(vlen);
        if (!write_all(sfd, &nk, 4) || !write_all(sfd, &nv, 4) ||
            (klen && !write_all(sfd, kv.first.data(), klen)) ||
            (vlen && !write_all(sfd, kv.second.data(), vlen))) {
            ::close(sfd); ::unlink(tmp.c_str());
            cerr << "Compaction: failed writing snapshot tmp\n";
            return false;
        }
    }
    ::fsync(sfd);
    ::close(sfd);
    if (rename(tmp.c_str(), snapshot_path_.c_str()) != 0) {
        cerr << "Compaction: rename failed: " << strerror(errno) << "\n";
        ::unlink(tmp.c_str());
        return false;
    }
    {
        lock_guard<mutex> lg(wal_fd_mu_);
        if (wal_fd_ >= 0) ::close(wal_fd_);
        wal_fd_ = ::open(wal_path_.c_str(), O_CREAT | O_TRUNC | O_WRONLY | O_APPEND, 0644);
        if (wal_fd_ < 0) {
            cerr << "Compaction: failed to reopen WAL for truncation: " << strerror(errno) << "\n";
        }
    }
    if (verbose_) cerr << "[" << now_ms() << "] Compaction done (snapshot written, WAL truncated)\n";
    return true;
}

bool KVStore::wal_write_put_no_fsync(const string &key, const string &value) {
    lock_guard<mutex> lg(wal_fd_mu_);
    if (wal_fd_ < 0) return false;
    uint8_t op = 'P';
    uint32_t klen = key.size(), vlen = value.size();
    uint32_t nk = htonl(klen), nv = htonl(vlen);
    return write_all(wal_fd_, &op, 1) && write_all(wal_fd_, &nk, 4) && write_all(wal_fd_, &nv, 4) &&
           (klen == 0 || write_all(wal_fd_, key.data(), klen)) &&
           (vlen == 0 || write_all(wal_fd_, value.data(), vlen));
}

bool KVStore::wal_write_del_no_fsync(const string &key) {
    lock_guard<mutex> lg(wal_fd_mu_);
    if (wal_fd_ < 0) return false;
    uint8_t op = 'D';
    uint32_t klen = key.size();
    uint32_t nk = htonl(klen);
    return write_all(wal_fd_, &op, 1) && write_all(wal_fd_, &nk, 4) &&
           (klen == 0 || write_all(wal_fd_, key.data(), klen));
}

void KVStore::wal_flusher() {
    while (!shutdown_flag_) {
        this_thread::sleep_for(chrono::milliseconds(max(1, flush_interval_ms_)));
        flush_wal_now();
    }
    flush_wal_now();
}

void KVStore::compactor_loop() {
    while (!shutdown_flag_) {
        this_thread::sleep_for(chrono::milliseconds(compact_interval_ms_));
        if (shutdown_flag_) break;
        perform_compaction();
    }
}

void KVStore::load_snapshot_if_exists() {
    int sfd = ::open(snapshot_path_.c_str(), O_RDONLY);
    if (sfd < 0) return;
    if (verbose_) cerr << "Loading snapshot: " << snapshot_path_ << "\n";
    while (true) {
        uint32_t nk, nv;
        if (!read_all(sfd, &nk, 4) || !read_all(sfd, &nv, 4)) break;
        uint32_t klen = ntohl(nk), vlen = ntohl(nv);
        string key, val;
        key.resize(klen);
        val.resize(vlen);
        if ((klen && !read_all(sfd, &key[0], klen)) || (vlen && !read_all(sfd, &val[0], vlen))) break;
        do_put_nolog(key, val);
        puts_++;
    }
    ::close(sfd);
    if (verbose_) cerr << "Snapshot load complete\n";
}

void KVStore::replay_wal() {
    int fd = ::open(wal_path_.c_str(), O_RDONLY);
    if (fd < 0) return;
    if (verbose_) cerr << "Replaying WAL: " << wal_path_ << "\n";
    while (true) {
        uint8_t op;
        if (!read_all(fd, &op, 1)) break;
        if (op == 'P') {
            uint32_t nk, nv;
            if (!read_all(fd, &nk, 4) || !read_all(fd, &nv, 4)) break;
            uint32_t klen = ntohl(nk), vlen = ntohl(nv);
            string key, val;
            key.resize(klen);
            val.resize(vlen);
            if ((klen && !read_all(fd, &key[0], klen)) || (vlen && !read_all(fd, &val[0], vlen))) break;
            do_put_nolog(key, val);
            puts_++;
        } else if (op == 'D') {
            uint32_t nk;
            if (!read_all(fd, &nk, 4)) break;
            uint32_t klen = ntohl(nk);
            string key;
            key.resize(klen);
            if (klen && !read_all(fd, &key[0], klen)) break;
            do_del_nolog(key);
            dels_++;
        }
    }
    ::close(fd);
    if (verbose_) cerr << "WAL replay complete\n";
}

void KVStore::do_put_nolog(const string &key, const string &value) {
    auto it = map_.find(key);
    if (it != map_.end()) {
        lru_.erase(it->second.it);
    }
    lru_.push_front(key);
    map_[key] = {value, lru_.begin(), 0};
    if (map_.size() > max_entries_) evict_one_nolog();
}

bool KVStore::do_del_nolog(const string &key) {
    auto it = map_.find(key);
    if (it == map_.end()) return false;
    lru_.erase(it->second.it);
    map_.erase(it);
    return true;
}

void KVStore::evict_one_nolog() {
    if (lru_.empty()) return;
    string key_to_evict = lru_.back();
    lru_.pop_back();
    map_.erase(key_to_evict);
    evictions_++;
}