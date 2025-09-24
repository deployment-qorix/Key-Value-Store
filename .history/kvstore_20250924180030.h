#pragma once

#include <atomic>
#include <string>
#include <thread>
#include <mutex>
#include <unordered_map>
#include <list>
#include <optional>
#include <vector>

using namespace std;

// QCSIDM_SRS_041: Use mutexes to ensure thread safety
// QCSIDM_SRS_043: Support multiple concurrent clients
class KVStore {
public:
    // QCSIDM_SRS_024, QCSIDM_SRS_036: Allow WAL file path configuration
    KVStore(const string &wal_path, const string &snapshot_path, size_t max_entries = 10000,
            int flush_ms = 200, int compact_ms = 60000, bool verbose=false, const string& password = "");
    ~KVStore();

    // QCSIDM_SRS_001: Support PUT command
    bool put(const string &key, const string &value);
    // QCSIDM_SRS_002: Support GET command
    bool get(const string &key, string &out);
    // QCSIDM_SRS_003: Support DEL command
    bool del(const string &key);
    // QCSIDM_SRS_004: Support STATS command
    string stats();
    // QCSIDM_SRS_006: Support SAVE command
    bool save_snapshot_text(const string &path);
    void flush_wal_now();
    // QCSIDM_SRS_038: Compact WAL periodically
    bool perform_compaction();
    // QCSIDM_SRS_139: Support INCR command
    optional<int64_t> incr(const string &key);
    // QCSIDM_SRS_140: Support DECR command
    optional<int64_t> decr(const string &key);
    // QCSIDM_SRS_142: Support APPEND command
    optional<size_t> append(const string &key, const string &value);
    // QCSIDM_SRS_129: Support EXPIRE command
    bool expire(const string &key, int seconds);
    // QCSIDM_SRS_130: Support TTL command
    int64_t ttl(const string &key);
    // QCSIDM_SRS_113: Support EXEC command
    vector<string> execute_transaction(const vector<string>& commands);
    // QCSIDM_SRS_160: Support AUTH command
    bool check_auth(const string& pass);
    // QCSIDM_SRS_145: Support EXISTS command
    bool exists(const string& key);
    // QCSIDM_SRS_143: Support STRLEN command
    optional<size_t> strlen(const string& key);
    // QCSIDM_SRS_144: Support GETSET command
    optional<string> getset(const string& key, const string& value);
    // QCSIDM_SRS_169: Support RENAME command
    bool rename(const string& old_key, const string& new_key);

private:
    // QCSIDM_SRS_022: LRU should run in O(1) time (achieved with map and list)
    struct Entry {
        string value;
        list<string>::iterator it;
        uint64_t expires_at_ms = 0; // QCSIDM_SRS_168: Refactor value storage for TTL
    };
    unordered_map<string, Entry> map_;
    list<string> lru_;
    size_t max_entries_;

    // QCSIDM_SRS_050: Use atomic counters for stats
    // QCSIDM_SRS_081 to QCSIDM_SRS_090: Track all stats
    atomic<uint64_t> puts_{0}, dels_{0}, hits_{0}, misses_{0}, evictions_{0};
    string wal_path_, snapshot_path_;
    int wal_fd_;
    mutex wal_fd_mu_;
    int flush_interval_ms_, compact_interval_ms_;
    // QCSIDM_SRS_044: Allow background thread for WAL flushing
    thread flusher_thread_;
    thread compactor_thread_;
    atomic<bool> shutdown_flag_;
    bool verbose_;
    string password_; // QCSIDM_SRS_159: Support --requirepass
    mutex mu_;

    // QCSIDM_SRS_031, QCSIDM_SRS_040: WAL write helpers
    bool wal_write_put_no_fsync(const string &key, const string &value, uint64_t expires_at_ms);
    bool wal_write_del_no_fsync(const string &key);
    bool wal_write_expire_no_fsync(const string &key, uint64_t expires_at_ms);

    void wal_flusher();
    void compactor_loop();
    // QCSIDM_SRS_034: Recover state by replaying WAL on startup
    void load_snapshot_if_exists();
    void replay_wal();
    
    // Internal implementations of core ops
    void do_put_nolog(const string &key, const string &value);
    bool do_del_nolog(const string &key);
    // QCSIDM_SRS_021, QCSIDM_SRS_023: Eviction logic
    void evict_one_nolog();
    bool is_key_expired(const Entry& entry);
};