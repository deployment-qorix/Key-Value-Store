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

KVStore::KVStore(const string &wal_path, const string &snapshot_path, size_t max_entries, int flush_ms, int compact_ms, bool verbose)
    : wal_path_(wal_path), snapshot_path_(snapshot_path), max_entries_(max_entries),
      flush_interval_ms_(flush_ms), compact_interval_ms_(compact_ms),
      verbose_(verbose), wal_fd_(-1), shutdown_flag_(false)
{
    load_snapshot_if_exists();
    replay_wal();
    wal_fd_ = ::open(wal_path_.c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
    if (wal_fd_ < 0) { cerr << "Warning: cannot open WAL '" << wal_path_ << "': " << strerror(errno) << "\n"; }
    if (wal_fd_ >= 0 && flush_interval_ms_ > 0) flusher_thread_ = thread(&KVStore::wal_flusher, this);
    if (compact_interval_ms_ > 0) compactor_thread_ = thread(&KVStore::compactor_loop, this);
}

KVStore::~KVStore() {
    shutdown_flag_ = true;
    if (flusher_thread_.joinable()) flusher_thread_.join();
    if (compactor_thread_.joinable()) compactor_thread_.join();
    if (wal_fd_ >= 0) ::close(wal_fd_);
}

bool KVStore::is_key_expired(const Entry& entry) {
    if (entry.expires_at_ms == 0) return false;
    return now_ms() >= entry.expires_at_ms;
}

// ... (put, get, del, incr, decr, append, expire, ttl functions with TTL logic) ...

vector<string> KVStore::execute_transaction(const vector<string>& commands) {
    vector<string> results;
    lock_guard<mutex> lg(mu_);

    for (const auto& line : commands) {
        istringstream iss(line);
        string cmd_str; iss >> cmd_str;
        string cmd_upper = to_upper(cmd_str);

        if (cmd_upper == "PUT") {
            string key, value;
            iss >> key;
            getline(iss, value);
            value = trim(value);
            if (key.empty() || value.empty()) {
                results.push_back("ERROR: syntax error");
                continue;
            }
            wal_write_put_no_fsync(key, value);
            do_put_nolog(key, value);
            map_.at(key).expires_at_ms = 0;
            puts_++;
            results.push_back("OK");
        } else if (cmd_upper == "INCR") {
            string key;
            if (!(iss >> key)) {
                 results.push_back("ERROR: syntax error");
                 continue;
            }
            string current_val_str = "0";
            auto it = map_.find(key);
            if (it != map_.end() && !is_key_expired(it->second)) { current_val_str = it->second.value; }
            long long val;
            try {
                val = stoll(current_val_str);
                val++;
                string new_val_str = to_string(val);
                wal_write_put_no_fsync(key, new_val_str);
                do_put_nolog(key, new_val_str);
                map_.at(key).expires_at_ms = 0;
                puts_++;
                results.push_back(to_string(val));
            } catch (const std::exception& e) {
                results.push_back("ERROR: Value is not an integer");
            }
        } else {
            results.push_back("ERROR: Command not supported in transaction yet");
        }
    }
    return results;
}

// ... (rest of kvstore.cpp file) ...