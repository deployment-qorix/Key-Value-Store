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

// ... (All other function implementations are here) ...