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
    // UPDATED: Added password to constructor
    KVStore(const string &wal_path, const string &snapshot_path, size_t max_entries = 10000,
            int flush_ms = 200, int compact_ms = 60000, bool verbose=false, const string& password = "");
    ~KVStore();

    // ... (put, get, del, etc.) ...
    vector<string> execute_transaction(const vector<string>& commands);
    bool check_auth(const string& pass); // NEW

private:
    // ... (all other private members) ...
    bool verbose_;
    string password_; // NEW
    mutex mu_;

    // ... (all other private functions) ...
};