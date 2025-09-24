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
#include <vector>

static uint64_t now_ms() {
    return chrono::duration_cast<chrono::milliseconds>(chrono::system_clock::now().time_since_epoch()).count();
}

static bool read_all(int fd, void *buf, size_t n) {
    char *p = (char*)buf;
    size_t off = 0;
    while (off < n) {
        ssize_t r = ::read(fd, p + off, n - off);
        if (r < 0) { if (errno == EINTR) continue; return false; }
        if (r == 0) return false;
        off += (size_t)r;
    }
    return true;
}

static bool write_all(int fd, const void *buf, size_t n) {
    const char *p = (const char*)buf;
    size_t off = 0;
    while (off < n) {
        ssize_t w = ::write(fd, p + off, n - off);
        if (w <= 0) { if (errno == EINTR) continue; return false; }
        off += (size_t)w;
    }
    return true;
}

static inline string trim(const string &s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    if (a==string::npos) return "";
    size_t b = s.find_last_not_of(" \t\r\n");
    return s.substr(a, b-a+1);
}

static inline string to_upper(string s){ for(auto &c:s) c = toupper((unsigned char)c); return s; }


KVStore::KVStore(const string &wal_path, const string &snapshot_path, size_t max_entries,
                 int flush_ms, int compact_ms, bool verbose, const string& password)
    : wal_path_(wal_path), snapshot_path_(snapshot_path), max_entries_(max_entries),
      flush_interval_ms_(flush_ms), compact_interval_ms_(compact_ms),
      verbose_(verbose), password_(password), wal_fd_(-1), shutdown_flag_(false)
{
    // QCSIDM_SRS_034: Recover state by replaying WAL on startup
    load_snapshot_if_exists();
    replay_wal();
    wal_fd_ = ::open(wal_path_.c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
    if (wal_fd_ < 0) {
        // QCSIDM_SRS_075: Handle file system errors for WAL
        cerr << "Warning: cannot open WAL '" << wal_path_ << "': " << strerror(errno) << "\n";
    }
    // QCSIDM_SRS_033: Flush WAL to disk periodically
    if (wal_fd_ >= 0 && flush_interval_ms_ > 0) flusher_thread_ = thread(&KVStore::wal_flusher, this);
    // QCSIDM_SRS_038: Compact WAL periodically
    if (compact_interval_ms_ > 0) compactor_thread_ = thread(&KVStore::compactor_loop, this);
}

KVStore::~KVStore() {
    shutdown_flag_ = true;
    if (flusher_thread_.joinable()) flusher_thread_.join();
    if (compactor_thread_.joinable()) compactor_thread_.join();
    if (wal_fd_ >= 0) ::close(wal_fd_);
}

// QCSIDM_SRS_132: Expired keys should be passively deleted upon access
bool KVStore::is_key_expired(const Entry& entry) {
    if (entry.expires_at_ms == 0) return false;
    return now_ms() >= entry.expires_at_ms;
}

bool KVStore::put(const string &key, const string &value) {
    lock_guard<mutex> lg(mu_);
    do_put_nolog(key, value);
    // QCSIDM_SRS_134: PUT/SET command on a key should clear its existing TTL
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, value, 0);
    puts_++; // QCSIDM_SRS_082: Track total PUT requests
    return true;
}

// QCSIDM_SRS_016: Return NOT FOUND when key missing
// QCSIDM_SRS_131: GET command on an expired key must return NOT FOUND
bool KVStore::get(const string &key, string &out) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) {
        misses_++; // QCSIDM_SRS_090: Track miss count
        return false;
    }
    if (is_key_expired(it->second)) {
        lru_.erase(it->second.it);
        map_.erase(it);
        misses_++;
        return false;
    }
    // QCSIDM_SRS_021: Implement Least Recently Used eviction policy (update on access)
    lru_.erase(it->second.it);
    lru_.push_front(key);
    it->second.it = lru_.begin();
    out = it->second.value;
    hits_++; // QCSIDM_SRS_089: Track hit count
    return true;
}

bool KVStore::del(const string &key) {
    lock_guard<mutex> lg(mu_);
    bool existed = do_del_nolog(key);
    if (existed) {
        wal_write_del_no_fsync(key);
        dels_++; // QCSIDM_SRS_083: Track total DEL requests
    }
    return existed;
}

// QCSIDM_SRS_141: INCR/DECR must return an error if value is not an integer
optional<int64_t> KVStore::incr(const string &key) {
    lock_guard<mutex> lg(mu_);
    string current_val_str = "0";
    auto it = map_.find(key);
    if (it != map_.end() && !is_key_expired(it->second)) { current_val_str = it->second.value; }
    long long val;
    try {
        val = stoll(current_val_str);
    } catch (const std::exception& e) { return nullopt; }
    val++;
    string new_val_str = to_string(val);
    do_put_nolog(key, new_val_str);
    map_.at(key).expires_at_ms = 0;
    // QCSIDM_SRS_147: INCR operation must be written to WAL
    wal_write_put_no_fsync(key, new_val_str, 0);
    puts_++;
    return val;
}

optional<int64_t> KVStore::decr(const string &key) {
    lock_guard<mutex> lg(mu_);
    string current_val_str = "0";
    auto it = map_.find(key);
    if (it != map_.end() && !is_key_expired(it->second)) { current_val_str = it->second.value; }
    long long val;
    try {
        val = stoll(current_val_str);
    } catch (const std::exception& e) { return nullopt; }
    val--;
    string new_val_str = to_string(val);
    do_put_nolog(key, new_val_str);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, new_val_str, 0);
    puts_++;
    return val;
}

optional<size_t> KVStore::append(const string &key, const string &value) {
    lock_guard<mutex> lg(mu_);
    string current_val_str = "";
    auto it = map_.find(key);
    if (it != map_.end() && !is_key_expired(it->second)) { current_val_str = it->second.value; }
    current_val_str += value;
    do_put_nolog(key, current_val_str);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, current_val_str, 0);
    puts_++;
    return current_val_str.length();
}

bool KVStore::expire(const string &key, int seconds) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    if (it == map_.end() || is_key_expired(it->second)) { return false; }
    it->second.expires_at_ms = now_ms() + (static_cast<uint64_t>(seconds) * 1000);
    // QCSIDM_SRS_137: EXPIRE commands must be written to the WAL
    wal_write_expire_no_fsync(key, it->second.expires_at_ms);
    return true;
}

int64_t KVStore::ttl(const string &key) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) return -2;
    if (is_key_expired(it->second)) {
        lru_.erase(it->second.it);
        map_.erase(it);
        return -2;
    }
    if (it->second.expires_at_ms == 0) return -1;
    return (it->second.expires_at_ms - now_ms()) / 1000;
}

// QCSIDM_SRS_115: Ensure atomicity: no other client commands can interleave during EXEC
// QCSIDM_SRS_118: Write transaction commands to WAL only upon successful EXEC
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
            do_put_nolog(key, value);
            map_.at(key).expires_at_ms = 0;
            wal_write_put_no_fsync(key, value, 0);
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
                do_put_nolog(key, new_val_str);
                map_.at(key).expires_at_ms = 0;
                wal_write_put_no_fsync(key, new_val_str, 0);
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

bool KVStore::check_auth(const string& pass) {
    if (password_.empty()) {
        return true;
    }
    return password_ == pass;
}

bool KVStore::exists(const string& key) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) return false;
    if (is_key_expired(it->second)) return false;
    return true;
}

optional<size_t> KVStore::strlen(const string& key) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    if (it == map_.end() || is_key_expired(it->second)) { return nullopt; }
    return it->second.value.length();
}

optional<string> KVStore::getset(const string& key, const string& value) {
    lock_guard<mutex> lg(mu_);
    auto it = map_.find(key);
    optional<string> old_value;
    if (it != map_.end() && !is_key_expired(it->second)) {
        old_value = it->second.value;
    }
    do_put_nolog(key, value);
    map_.at(key).expires_at_ms = 0;
    wal_write_put_no_fsync(key, value, 0);
    puts_++;
    return old_value;
}

bool KVStore::rename(const string& old_key, const string& new_key) {
    lock_guard<mutex> lg(mu_);
    if (old_key == new_key) return true;
    auto it_old = map_.find(old_key);
    if (it_old == map_.end() || is_key_expired(it_old->second)) {
        return false;
    }
    string value = it_old->second.value;
    uint64_t expires_at_ms = it_old->second.expires_at_ms;
    do_del_nolog(old_key);
    wal_write_del_no_fsync(old_key);
    dels_++;
    do_put_nolog(new_key, value);
    map_.at(new_key).expires_at_ms = expires_at_ms;
    wal_write_put_no_fsync(new_key, value, expires_at_ms);
    puts_++;
    return true;
}

// QCSIDM_SRS_081 to QCSIDM_SRS_090: Stats & Monitoring
string KVStore::stats() {
    lock_guard<mutex> lg(mu_);
    ostringstream oss;
    oss << "keys=" << map_.size()
        << ", puts=" << puts_.load() << ", dels=" << dels_.load()
        << ", hits=" << hits_.load() << ", misses=" << misses_.load()
        << ", evictions=" << evictions_.load();
    return oss.str();
}

bool KVStore::save_snapshot_text(const string &path) {
    lock_guard<mutex> lg(mu_);
    ofstream of(path, ios::trunc);
    if (!of) return false;
    for (auto &kv : map_) {
        of << kv.first << '\t' << kv.second.value << '\n';
    }
    return of.good();
}

// QCSIDM_SRS_039: Ensure WAL writes are durable (fsync)
void KVStore::flush_wal_now() {
    lock_guard<mutex> lg(wal_fd_mu_);
    if (wal_fd_ >= 0) ::fsync(wal_fd_);
}

bool KVStore::perform_compaction() {
    if (verbose_) cerr << "[" << now_ms() << "] Starting compaction...\n";
    vector<pair<string, Entry>> snapshot_copy;
    {
        lock_guard<mutex> lg(mu_);
        snapshot_copy.reserve(map_.size());
        for (auto &kv : map_) {
            if (!is_key_expired(kv.second)) {
                snapshot_copy.push_back({kv.first, kv.second});
            }
        }
    }
    string tmp = snapshot_path_ + ".tmp";
    int sfd = ::open(tmp.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (sfd < 0) {
        cerr << "Compaction: failed to open tmp snapshot file: " << strerror(errno) << "\n";
        return false;
    }
    for (auto &kvp : snapshot_copy) {
        uint32_t klen = kvp.first.size(), vlen = kvp.second.value.size();
        uint64_t expires_at = kvp.second.expires_at_ms;
        uint32_t nk = htonl(klen), nv = htonl(vlen);
        uint64_t ne = htobe64(expires_at);
        if (!write_all(sfd, &nk, 4) || !write_all(sfd, &nv, 4) || !write_all(sfd, &ne, 8) ||
            (klen && !write_all(sfd, kvp.first.data(), klen)) ||
            (vlen && !write_all(sfd, kvp.second.value.data(), vlen))) {
            ::close(sfd); ::unlink(tmp.c_str());
            cerr << "Compaction: failed writing snapshot tmp\n";
            return false;
        }
    }
    ::fsync(sfd);
    ::close(sfd);
    if (rename(tmp.c_str(), snapshot_path_.c_str()) != 0) {
        cerr << "Compaction: rename failed: " << strerror(errno) << "\n";
        ::unlink(tmp.c_str());
        return false;
    }
    {
        lock_guard<mutex> lg(wal_fd_mu_);
        if (wal_fd_ >= 0) ::close(wal_fd_);
        wal_fd_ = ::open(wal_path_.c_str(), O_CREAT | O_TRUNC | O_WRONLY | O_APPEND, 0644);
        if (wal_fd_ < 0) {
            cerr << "Compaction: failed to reopen WAL for truncation: " << strerror(errno) << "\n";
        }
    }
    if (verbose_) cerr << "[" << now_ms() << "] Compaction done (snapshot written, WAL truncated)\n";
    return true;
}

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

bool KVStore::wal_write_del_no_fsync(const string &key) {
    lock_guard<mutex> lg(wal_fd_mu_);
    if (wal_fd_ < 0) return false;
    uint8_t op = 'D';
    uint32_t klen = key.size();
    uint32_t nk = htonl(klen);
    return write_all(wal_fd_, &op, 1) && write_all(wal_fd_, &nk, 4) &&
           (klen == 0 || write_all(wal_fd_, key.data(), klen));
}

bool KVStore::wal_write_expire_no_fsync(const string &key, uint64_t expires_at_ms) {
    lock_guard<mutex> lg(wal_fd_mu_);
    if (wal_fd_ < 0) return false;
    uint8_t op = 'E';
    uint32_t klen = key.size();
    uint32_t nk = htonl(klen);
    uint64_t ne = htobe64(expires_at_ms);
    return write_all(wal_fd_, &op, 1) && write_all(wal_fd_, &nk, 4) && write_all(wal_fd_, &ne, 8) &&
           (klen == 0 || write_all(wal_fd_, key.data(), klen));
}

void KVStore::wal_flusher() {
    while (!shutdown_flag_) {
        this_thread::sleep_for(chrono::milliseconds(max(1, flush_interval_ms_)));
        flush_wal_now();
    }
    flush_wal_now();
}

void KVStore::compactor_loop() {
    while (!shutdown_flag_) {
        this_thread::sleep_for(chrono::milliseconds(compact_interval_ms_));
        if (shutdown_flag_) break;
        perform_compaction();
    }
}

void KVStore::load_snapshot_if_exists() {
    int sfd = ::open(snapshot_path_.c_str(), O_RDONLY);
    if (sfd < 0) return;
    if (verbose_) cerr << "Loading snapshot: " << snapshot_path_ << "\n";
    while (true) {
        uint32_t nk, nv;
        uint64_t ne;
        if (!read_all(sfd, &nk, 4) || !read_all(sfd, &nv, 4) || !read_all(sfd, &ne, 8)) break;
        uint32_t klen = ntohl(nk), vlen = ntohl(nv);
        uint64_t expires_at = be64toh(ne);
        string key, val;
        key.resize(klen);
        val.resize(vlen);
        if ((klen && !read_all(sfd, &key[0], klen)) || (vlen && !read_all(sfd, &val[0], vlen))) break;
        do_put_nolog(key, val);
        map_.at(key).expires_at_ms = expires_at;
        puts_++;
    }
    ::close(sfd);
    if (verbose_) cerr << "Snapshot load complete\n";
}

void KVStore::replay_wal() {
    int fd = ::open(wal_path_.c_str(), O_RDONLY);
    if (fd < 0) return;
    if (verbose_) cerr << "Replaying WAL: " << wal_path_ << "\n";
    while (true) {
        uint8_t op;
        if (!read_all(fd, &op, 1)) break;
        if (op == 'P') {
            uint32_t nk, nv;
            uint64_t ne;
            if (!read_all(fd, &nk, 4) || !read_all(fd, &nv, 4) || !read_all(fd, &ne, 8)) break;
            uint32_t klen = ntohl(nk), vlen = ntohl(nv);
            string key, val;
            key.resize(klen);
            val.resize(vlen);
            if ((klen && !read_all(fd, &key[0], klen)) || (vlen && !read_all(fd, &val[0], vlen))) break;
            do_put_nolog(key, val);
            map_.at(key).expires_at_ms = be64toh(ne);
            puts_++;
        } else if (op == 'D') {
            uint32_t nk;
            if (!read_all(fd, &nk, 4)) break;
            uint32_t klen = ntohl(nk);
            string key;
            key.resize(klen);
            if (klen && !read_all(fd, &key[0], klen)) break;
            do_del_nolog(key);
            dels_++;
        } else if (op == 'E') {
            uint32_t nk;
            uint64_t ne;
            if (!read_all(fd, &nk, 4) || !read_all(fd, &ne, 8)) break;
            uint32_t klen = ntohl(nk);
            string key;
            key.resize(klen);
            if (klen && !read_all(fd, &key[0], klen)) break;
            auto it = map_.find(key);
            if (it != map_.end()) {
                it->second.expires_at_ms = be64toh(ne);
            }
        }
    }
    ::close(fd);
    if (verbose_) cerr << "WAL replay complete\n";
}

void KVStore::do_put_nolog(const string &key, const string &value) {
    auto it = map_.find(key);
    if (it != map_.end()) {
        lru_.erase(it->second.it);
    }
    lru_.push_front(key);
    map_[key] = {value, lru_.begin(), 0};
    if (map_.size() > max_entries_) evict_one_nolog();
}

bool KVStore::do_del_nolog(const string &key) {
    auto it = map_.find(key);
    if (it == map_.end()) return false;
    lru_.erase(it->second.it);
    map_.erase(it);
    return true;
}

void KVStore::evict_one_nolog() {
    if (lru_.empty()) return;
    string key_to_evict = lru_.back();
    lru_.pop_back();
    map_.erase(key_to_evict);
    evictions_++;
}