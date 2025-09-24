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

class KVStore {
public:
    KVStore(const string &wal_path, const string &snapshot_path, size_t max_entries = 10000,
            int flush_ms = 200, int compact_ms = 60000, bool verbose=false, const string& password = "");
    ~KVStore();

    bool put(const string &key, const string &value);
    bool get(const string &key, string &out);
    bool del(const string &key);
    string stats();
    bool save_snapshot_text(const string &path);
    void flush_wal_now();
    bool perform_compaction();
    optional<int64_t> incr(const string &key);
    optional<int64_t> decr(const string &key);
    optional<size_t> append(const string &key, const string &value);
    bool expire(const string &key, int seconds);
    int64_t ttl(const string &key);
    vector<string> execute_transaction(const vector<string>& commands);
    bool check_auth(const string& pass);
    bool exists(const string& key);
    optional<size_t> strlen(const string& key);
    optional<string> getset(const string& key, const string& value);
    bool rename(const string& old_key, const string& new_key);

private:
    struct Entry {
        string value;
        list<string>::iterator it;
        uint64_t expires_at_ms = 0;
    };
    unordered_map<string, Entry> map_;
    list<string> lru_;
    size_t max_entries_;

    atomic<uint64_t> puts_{0}, dels_{0}, hits_{0}, misses_{0}, evictions_{0};
    string wal_path_, snapshot_path_;
    int wal_fd_;
    mutex wal_fd_mu_;
    int flush_interval_ms_, compact_interval_ms_;
    thread flusher_thread_, compactor_thread_;
    atomic<bool> shutdown_flag_;
    bool verbose_;
    string password_;
    mutex mu_;

    bool wal_write_put_no_fsync(const string &key, const string &value, uint64_t expires_at_ms);
    bool wal_write_del_no_fsync(const string &key);
    bool wal_write_expire_no_fsync(const string &key, uint64_t expires_at_ms);
    void wal_flusher();
    void compactor_loop();
    void load_snapshot_if_exists();
    void replay_wal();
    void do_put_nolog(const string &key, const string &value);
    bool do_del_nolog(const string &key);
    void evict_one_nolog();
    bool is_key_expired(const Entry& entry);
};