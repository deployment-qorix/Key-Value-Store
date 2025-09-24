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

static uint64_t now_ms() { /* ... */ }
static bool read_all(int fd, void *buf, size_t n) { /* ... */ }
static bool write_all(int fd, const void *buf, size_t n) { /* ... */ }
static inline string trim(const string &s) { /* ... */ }
static inline string to_upper(string s){ /* ... */ }

KVStore::KVStore(const string &wal_path, const string &snapshot_path, size_t max_entries,
                 int flush_ms, int compact_ms, bool verbose, const string& password)
    : wal_path_(wal_path), snapshot_path_(snapshot_path), max_entries_(max_entries),
      flush_interval_ms_(flush_ms), compact_interval_ms_(compact_ms),
      verbose_(verbose), password_(password), wal_fd_(-1), shutdown_flag_(false)
{
    load_snapshot_if_exists();
    replay_wal();
    wal_fd_ = ::open(wal_path_.c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
    if (wal_fd_ < 0) { cerr << "Warning: cannot open WAL '" << wal_path_ << "': " << strerror(errno) << "\n"; }
    if (wal_fd_ >= 0 && flush_interval_ms_ > 0) flusher_thread_ = thread(&KVStore::wal_flusher, this);
    if (compact_interval_ms_ > 0) compactor_thread_ = thread(&KVStore::compactor_loop, this);
}

KVStore::~KVStore() { /* ... */ }
bool KVStore::is_key_expired(const Entry& entry) { /* ... */ }

bool KVStore::put(const string &key, const string &value) {
    lock_guard<mutex> lg(mu_);
    do_put_nolog(key, value);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, value, 0); // FIXED
    puts_++;
    return true;
}

// ... (get and del are fine) ...

optional<int64_t> KVStore::incr(const string &key) {
    lock_guard<mutex> lg(mu_);
    // ... (logic) ...
    string new_val_str = to_string(val);
    do_put_nolog(key, new_val_str);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, new_val_str, 0); // FIXED
    puts_++;
    return val;
}

optional<int64_t> KVStore::decr(const string &key) {
    lock_guard<mutex> lg(mu_);
    // ... (logic) ...
    string new_val_str = to_string(val);
    do_put_nolog(key, new_val_str);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, new_val_str, 0); // FIXED
    puts_++;
    return val;
}

optional<size_t> KVStore::append(const string &key, const string &value) {
    lock_guard<mutex> lg(mu_);
    // ... (logic) ...
    current_val_str += value;
    do_put_nolog(key, current_val_str);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, current_val_str, 0); // FIXED
    puts_++;
    return current_val_str.length();
}

optional<string> KVStore::getset(const string& key, const string& value) {
    lock_guard<mutex> lg(mu_);
    // ... (logic) ...
    do_put_nolog(key, value);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, value, 0); // FIXED
    puts_++;
    return old_value;
}

bool KVStore::rename(const string& old_key, const string& new_key) {
    lock_guard<mutex> lg(mu_);
    // ... (logic) ...
    wal_write_del_no_fsync(old_key);
    do_del_nolog(old_key);
    dels_++;
    do_put_nolog(new_key, value);
    map_.at(new_key).expires_at_ms = expires_at_ms;
    wal_write_put_no_fsync(new_key, value, expires_at_ms); // FIXED
    puts_++;
    return true;
}

vector<string> KVStore::execute_transaction(const vector<string>& commands) {
    lock_guard<mutex> lg(mu_);
    // ...
    // inside PUT block:
    wal_write_put_no_fsync(key, value, 0); // FIXED
    // ...
    // inside INCR block:
    wal_write_put_no_fsync(key, new_val_str, 0); // FIXED
    // ...
}

// The DEFINITION of the function must also be updated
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

// ... (rest of the file is the same) ...