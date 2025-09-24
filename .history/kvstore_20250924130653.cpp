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

KVStore::KVStore(/*...constructor...*/) { /*... full constructor body ...*/ }
KVStore::~KVStore() { /*... full destructor body ...*/ }

bool KVStore::is_key_expired(const Entry& entry) { /* ... */ }

bool KVStore::put(const string &key, const string &value) {
    lock_guard<mutex> lg(mu_);
    do_put_nolog(key, value);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, value, 0);
    puts_++;
    return true;
}
// ... (get, del are the same) ...
optional<int64_t> KVStore::incr(const string &key) {
    lock_guard<mutex> lg(mu_);
    // ...
    string new_val_str = to_string(val);
    do_put_nolog(key, new_val_str);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, new_val_str, 0);
    puts_++;
    return val;
}
// ... (decr, append, getset, rename are updated similarly to save expiration) ...

bool KVStore::expire(const string &key, int seconds) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    if (it == map_.end() || is_key_expired(it->second)) { return false; }
    it->second.expires_at_ms = now_ms() + (static_cast<uint64_t>(seconds) * 1000);
    wal_write_expire_no_fsync(key, it->second.expires_at_ms);
    return true;
}

// ... (ttl, exists, strlen, execute_transaction, check_auth, stats, etc are the same) ...

bool KVStore::perform_compaction() {
    if (verbose_) cerr << "[" << now_ms() << "] Starting compaction...\n";
    vector<pair<string, Entry>> snapshot_copy;
    {
        lock_guard<mutex> lg(mu_);
        snapshot_copy.reserve(map_.size());
        for (auto &kv : map_) {
            if (!is_key_expired(kv.second)) {
                snapshot_copy.push_back({kv.first, kv.second});
            }
        }
    }
    string tmp = snapshot_path_ + ".tmp";
    int sfd = ::open(tmp.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (sfd < 0) { /* error */ return false; }
    for (auto &kv : snapshot_copy) {
        uint32_t klen = kv.first.size(), vlen = kv.second.value.size();
        uint64_t expires_at = kv.second.expires_at_ms;
        uint32_t nk = htonl(klen), nv = htonl(vlen);
        uint64_t ne = htobe64(expires_at);
        if (!write_all(sfd, &nk, 4) || !write_all(sfd, &nv, 4) || !write_all(sfd, &ne, 8) ||
            (klen && !write_all(sfd, kv.first.data(), klen)) ||
            (vlen && !write_all(sfd, kv.second.value.data(), vlen))) {
            // ... error handling ...
        }
    }
    // ... (rest of compaction) ...
}

bool KVStore::wal_write_put_no_fsync(const string &key, const string &value, uint64_t expires_at_ms) {
    lock_guard<mutex> lg(wal_fd_mu_);
    if (wal_fd_ < 0) return false;
    uint8_t op = 'P';
    uint32_t klen = key.size(), vlen = value.size();
    uint32_t nk = htonl(klen), nv = htonl(vlen);
    uint64_t ne = htobe64(expires_at_ms);
    return write_all(wal_fd_, &op, 1) && write_all(wal_fd_, &nk, 4) && write_all(wal_fd_, &nv, 4) &&
           write_all(wal_fd_, &ne, 8) &&
           (klen == 0 || write_all(wal_fd_, key.data(), klen)) &&
           (vlen == 0 || write_all(wal_fd_, value.data(), vlen));
}

bool KVStore::wal_write_expire_no_fsync(const string &key, uint64_t expires_at_ms) {
    lock_guard<mutex> lg(wal_fd_mu_);
    if (wal_fd_ < 0) return false;
    uint8_t op = 'E';
    uint32_t klen = key.size();
    uint32_t nk = htonl(klen);
    uint64_t ne = htobe64(expires_at_ms);
    return write_all(wal_fd_, &op, 1) && write_all(wal_fd_, &nk, 4) && write_all(wal_fd_, &ne, 8) &&
           (klen == 0 || write_all(wal_fd_, key.data(), klen));
}

void KVStore::load_snapshot_if_exists() {
    int sfd = ::open(snapshot_path_.c_str(), O_RDONLY);
    if (sfd < 0) return;
    if (verbose_) cerr << "Loading snapshot: " << snapshot_path_ << "\n";
    while (true) {
        uint32_t nk, nv;
        uint64_t ne;
        if (!read_all(sfd, &nk, 4) || !read_all(sfd, &nv, 4) || !read_all(sfd, &ne, 8)) break;
        uint32_t klen = ntohl(nk), vlen = ntohl(nv);
        uint64_t expires_at = be64toh(ne);
        string key, val;
        key.resize(klen); val.resize(vlen);
        if ((klen && !read_all(sfd, &key[0], klen)) || (vlen && !read_all(sfd, &val[0], vlen))) break;
        do_put_nolog(key, val);
        map_.at(key).expires_at_ms = expires_at;
        puts_++;
    }
    ::close(sfd);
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
            uint64_t ne;
            if (!read_all(fd, &nk, 4) || !read_all(fd, &nv, 4) || !read_all(fd, &ne, 8)) break;
            uint32_t klen = ntohl(nk), vlen = ntohl(nv);
            string key, val;
            key.resize(klen); val.resize(vlen);
            if ((klen && !read_all(fd, &key[0], klen)) || (vlen && !read_all(fd, &val[0], vlen))) break;
            do_put_nolog(key, val);
            map_.at(key).expires_at_ms = be64toh(ne);
            puts_++;
        } else if (op == 'D') { /* ... */ } 
        else if (op == 'E') {
            uint32_t nk;
            uint64_t ne;
            if (!read_all(fd, &nk, 4) || !read_all(fd, &ne, 8)) break;
            uint32_t klen = ntohl(nk);
            string key;
            key.resize(klen);
            if (klen && !read_all(fd, &key[0], klen)) break;
            auto it = map_.find(key);
            if (it != map_.end()) {
                it->second.expires_at_ms = be64toh(ne);
            }
        }
    }
    ::close(fd);
}
// ... (rest of file) ...
     

void KVStore::do_put_nolog(const string &key, const string &value) {
    auto it = map_.find(key);
    if (it != map_.end()) {
        it->second.value = value;
        lru_.erase(it->second.it);
    }
    lru_.push_front(key);
    map_[key] = {value, lru_.begin()};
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