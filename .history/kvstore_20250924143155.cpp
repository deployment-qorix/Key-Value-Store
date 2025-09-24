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

// Helper function needed by methods in this file
static uint64_t now_ms() {
    return chrono::duration_cast<chrono::milliseconds>(chrono::system_clock::now().time_since_epoch()).count();
}

// Helper function for reading from files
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

// Helper function for writing to files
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

KVStore::KVStore(const string &wal_path, const string &snapshot_path, size_t max_entries,
                 int flush_ms, int compact_ms, bool verbose)
    : wal_path_(wal_path), snapshot_path_(snapshot_path), max_entries_(max_entries),
      flush_interval_ms_(flush_ms), compact_interval_ms_(compact_ms),
      verbose_(verbose), wal_fd_(-1), shutdown_flag_(false)
{
    load_snapshot_if_exists();
    replay_wal();
    wal_fd_ = ::open(wal_path_.c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
    if (wal_fd_ < 0) {
        cerr << "Warning: cannot open WAL '" << wal_path_ << "': " << strerror(errno) << "\n";
    }
    if (wal_fd_ >= 0 && flush_interval_ms_ > 0) flusher_thread_ = thread(&KVStore::wal_flusher, this);
    if (compact_interval_ms_ > 0) compactor_thread_ = thread(&KVStore::compactor_loop, this);
}

KVStore::~KVStore() {
    shutdown_flag_ = true;
    if (flusher_thread_.joinable()) flusher_thread_.join();
    if (compactor_thread_.joinable()) compactor_thread_.join();
    if (wal_fd_ >= 0) ::close(wal_fd_);
}

bool KVStore::put(const string &key, const string &value) {
    lock_guard<mutex> lg(mu_);
    wal_write_put_no_fsync(key, value);
    do_put_nolog(key, value);
    puts_++;
    return true;
}

bool KVStore::get(const string &key, string &out) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) {
        misses_++;
        return false;
    }
    lru_.erase(it->second.it);
    lru_.push_front(key);
    it->second.it = lru_.begin();
    out = it->second.value;
    hits_++;
    return true;
}

bool KVStore::del(const string &key) {
    lock_guard<mutex> lg(mu_);
    wal_write_del_no_fsync(key);
    bool existed = do_del_nolog(key);
    dels_++;
    return existed;
}

optional<int64_t> KVStore::incr(const string &key) {
    lock_guard<mutex> lg(mu_);
    string current_val_str = "0";
    auto it = map_.find(key);
    if (it != map_.end()) {
        current_val_str = it->second.value;
    }

    long long val;
    try {
        val = stoll(current_val_str);
    } catch (const std::exception& e) {
        return nullopt;
    }

    val++;
    string new_val_str = to_string(val);

    wal_write_put_no_fsync(key, new_val_str);
    do_put_nolog(key, new_val_str);
    puts_++;
    return val;
}

// NEW FUNCTION: Implementation for the DECR command
optional<int64_t> KVStore::decr(const string &key) {
    lock_guard<mutex> lg(mu_);
    string current_val_str = "0";
    auto it = map_.find(key);
    if (it != map_.end()) {
        current_val_str = it->second.value;
    }

    long long val;
    try {
        val = stoll(current_val_str);
    } catch (const std::exception& e) {
        return nullopt; // Value is not a valid integer
    }

    val--; // The only difference from INCR
    string new_val_str = to_string(val);

    wal_write_put_no_fsync(key, new_val_str);
    do_put_nolog(key, new_val_str);
    puts_++;

    return val;
}

// NEW FUNCTION: Implementation for the APPEND command
optional<size_t> KVStore::append(const string &key, const string &value) {
    lock_guard<mutex> lg(mu_);
    
    string current_val_str = "";
    auto it = map_.find(key);
    if (it != map_.end()) {
        current_val_str = it->second.value;
    }

    current_val_str += value; // Append the new value
    
    wal_write_put_no_fsync(key, current_val_str);
    do_put_nolog(key, current_val_str);
    puts_++;

    return current_val_str.length(); // Return the new length of the string
}

string KVStore::stats() {
    lock_guard<mutex> lg(mu_);
    ostringstream oss;
    oss << "keys=" << map_.size()
        << ", puts=" << puts_.load() << ", dels=" << dels_.load()
        << ", hits=" << hits_.load() << ", misses=" << misses_.load()
        << ", evictions=" << evictions_.load();
    return oss.str();
}

// ... rest of your kvstore.cpp file ...
// (save_snapshot_text, flush_wal_now, etc.)