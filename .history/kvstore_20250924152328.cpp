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

// ... (helpers: now_ms, read_all, write_all) ...

KVStore::KVStore(/*...constructor...*/) { /*...*/ }
KVStore::~KVStore() { /*...*/ }

bool KVStore::is_key_expired(const Entry& entry) { /*...*/ }

bool KVStore::put(const string &key, const string &value) { /*...*/ }
bool KVStore::get(const string &key, string &out) { /*...*/ }
bool KVStore::del(const string &key) { /*...*/ }
optional<int64_t> KVStore::incr(const string &key) { /*...*/ }
optional<int64_t> KVStore::decr(const string &key) { /*...*/ }
optional<size_t> KVStore::append(const string &key, const string &value) { /*...*/ }
bool KVStore::expire(const string &key, int seconds) { /*...*/ }
int64_t KVStore::ttl(const string &key) { /*...*/ }

vector<string> KVStore::execute_transaction(const vector<string>& commands) {
    vector<string> results;
    lock_guard<mutex> lg(mu_); // Lock ONCE for the entire transaction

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

// ... (rest of the functions: stats, save, compaction, wal, etc.) ...