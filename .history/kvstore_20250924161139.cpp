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

// ... (all helper functions: now_ms, read_all, write_all, trim, to_upper) ...
// ... (KVStore Constructor, Destructor, is_key_expired) ...
// ... (put, get, del, incr, decr, append, expire, ttl) ...

vector<string> KVStore::execute_transaction(const vector<string>& commands) {
    // ... (body of execute_transaction function) ...
}

bool KVStore::check_auth(const string& pass) {
    // ... (body of check_auth function) ...
}

bool KVStore::exists(const string& key) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) {
        return false;
    }
    if (is_key_expired(it->second)) {
        return false;
    }
    return true;
}

// ... (rest of the file: stats, save_snapshot_text, etc.) ...