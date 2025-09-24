#pragma once // Prevents the file from being included multiple times

#include <atomic>
#include <string>
#include <thread>
#include <mutex>
#include <unordered_map>
#include <list>
#include <optional>

// Use standard namespace to keep declarations clean
using namespace std;

class KVStore {
public:
    // Constructor and Destructor
    KVStore(const string &wal_path, const string &snapshot_path, size_t max_entries = 10000,
            int flush_ms = 200, int compact_ms = 60000, bool verbose=false);
    ~KVStore();

    // Public operations
    bool put(const string &key, const string &value);
    bool get(const string &key, string &out);
    bool del(const string &key);
    string stats();
    bool save_snapshot_text(const string &path);
    void flush_wal_now();
    void persist_counters();
    bool perform_compaction();
    optional<int64_t> incr(const string &key);
    optional<int64_t> decr(const string &key);
    optional<size_t> append(const string &key, const string &value);
    bool expire(const string &key, int seconds); // NEW
    int64_t ttl(const string &key);              // NEW

private:
    // Private data structures and methods
    // UPDATED: Added expires_at_ms to store expiration timestamp
    struct Entry {
        string value;
        list<string>::iterator it;
        uint64_t expires_at_ms = 0; // 0 means never expires
    };
    unordered_map<string, Entry> map_;
    list<string> lru_;
    size_t max_entries_;

    // Use std::atomic for thread-safe counters
    atomic<uint64_t> puts_{0};
    atomic<uint64_t> dels_{0};
    atomic<uint64_t> hits_{0};
    atomic<uint64_t> misses_{0};
    atomic<uint64_t> evictions_{0};

    string wal_path_;
    string snapshot_path_;
    int wal_fd_;
    mutex wal_fd_mu_; // Mutex specifically for WAL file descriptor access
    int flush_interval_ms_;
    int compact_interval_ms_;
    thread flusher_thread_;
    thread compactor_thread_;
    atomic<bool> shutdown_flag_;
    bool verbose_;

    mutex mu_; // The main mutex for map_ and lru_ data structures

    // WAL write helpers
    bool wal_write_put_no_fsync(const string &key, const string &value);
    bool wal_write_del_no_fsync(const string &key);
    bool wal_write_expire_no_fsync(const string &key, uint64_t timestamp); // NEW

    // Background thread loops
    void wal_flusher();
    void compactor_loop();

    // Startup helpers
    void load_snapshot_if_exists();
    void replay_wal();

    // Internal data operations that don't write to WAL (and assume mu_ is held)
    void do_put_nolog(const string &key, const string &value);
    bool do_del_nolog(const string &key);
    void evict_one_nolog();
    bool is_key_expired(const Entry& entry); // NEW
};