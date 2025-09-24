#include <iostream>
#include <string>
#include <vector>
#include <sstream>
#include <thread>
#include <atomic>
#include <csignal>
#include <cstring>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include "kvstore.h"

static bool write_all(int fd, const void *buf, size_t n) {
    const char *p = (const char*)buf; size_t off = 0;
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
static int make_listen_socket(int port, int backlog=16) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return -1;
    int one = 1;
    setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = INADDR_ANY;
    if (bind(sock, (sockaddr*)&addr, sizeof(addr)) < 0) { close(sock); return -1; }
    if (listen(sock, backlog) < 0) { close(sock); return -1; }
    return sock;
}

// QCSIDM_SRS_053: Handle concurrent requests from clients
void client_thread_fn(int client_fd, KVStore *store) {
    auto send_line = [&](const string &s){
        string out = s + "\n";
        write_all(client_fd, out.data(), out.size());
    };

    struct ClientState {
        bool in_transaction = false;
        vector<string> command_queue;
        bool authenticated = false;
    };
    ClientState state;

    send_line("Welcome to KVStore. Authenticate with AUTH <password> if required.");
    string buf;
    const int BUFSZ = 4096;
    vector<char> rbuf(BUFSZ);
    while (true) {
        ssize_t n = recv(client_fd, rbuf.data(), BUFSZ-1, 0);
        if (n <= 0) break;
        rbuf[n] = 0;
        buf.append(rbuf.data(), (size_t)n);
        while (true) {
            auto pos = buf.find('\n');
            if (pos == string::npos) break;
            string line = buf.substr(0, pos);
            buf.erase(0, pos+1);
            line = trim(line);
            if (line.empty()) continue;

            istringstream iss(line);
            string cmd; iss >> cmd;
            string cmdu = to_upper(cmd);

            // QCSIDM_SRS_161: Reject all other commands from unauthenticated clients
            if (!state.authenticated && store->check_auth("")) {
                state.authenticated = true;
            }
            if (!state.authenticated && cmdu != "AUTH" && cmdu != "EXIT" && cmdu != "QUIT") {
                send_line("ERROR: Authentication required. Use AUTH <password>.");
                continue;
            }

            // QCSIDM_SRS_111, QCSIDM_SRS_112, QCSIDM_SRS_114: Transaction commands
            if (state.in_transaction) {
                if (cmdu == "EXEC") {
                    vector<string> results = store->execute_transaction(state.command_queue);
                    send_line("EXEC results (" + to_string(results.size()) + " replies):");
                    for(const auto& res : results) { send_line("- " + res); }
                    state.in_transaction = false;
                    state.command_queue.clear();
                } else if (cmdu == "DISCARD") {
                    state.in_transaction = false;
                    state.command_queue.clear();
                    send_line("OK");
                } else if (cmdu == "MULTI") {
                    send_line("ERROR: MULTI commands cannot be nested");
                } else {
                    state.command_queue.push_back(line);
                    send_line("QUEUED");
                }
            } else {
                // --- Normal Command Processing ---
                // QCSIDM_SRS_160: Support AUTH command
                if (cmdu == "AUTH") {
                    string pass;
                    iss >> pass;
                    if (store->check_auth(pass)) {
                        state.authenticated = true;
                        send_line("OK");
                    } else {
                        send_line("ERROR: Invalid password");
                    }
                } else if (cmdu == "MULTI") {
                    state.in_transaction = true;
                    send_line("OK");
                } else if (cmdu == "EXIT" || cmdu == "QUIT") {
                    send_line("BYE");
                    close(client_fd);
                    return;
                } else if (cmdu == "PUT") {
                    string key, value;
                    iss >> key;
                    getline(iss, value);
                    value = trim(value);
                    if (key.empty() || value.empty()) { send_line("ERROR: PUT requires a key and a value"); continue; }
                    store->put(key, value);
                    send_line("OK");
                } else if (cmdu == "GET") {
                    string key; if (!(iss >> key)) { send_line("ERROR: GET requires a key"); continue; }
                    string value;
                    if (store->get(key, value)) send_line(value); else send_line("NOT FOUND");
                } else if (cmdu == "DEL") {
                    string key; if (!(iss >> key)) { send_line("ERROR: DEL requires a key"); continue; }
                    if (store->del(key)) send_line("OK"); else send_line("NOT FOUND");
                } else if (cmdu == "INCR") {
                    string key; if (!(iss >> key)) { send_line("ERROR: INCR requires a key"); continue; }
                    auto result = store->incr(key);
                    if (result) { send_line(to_string(*result)); } else { send_line("ERROR: Value is not an integer"); }
                } else if (cmdu == "DECR") {
                    string key; if (!(iss >> key)) { send_line("ERROR: DECR requires a key"); continue; }
                    auto result = store->decr(key);
                    if (result) { send_line(to_string(*result)); } else { send_line("ERROR: Value is not an integer"); }
                } else if (cmdu == "APPEND") {
                    string key, value;
                    iss >> key;
                    getline(iss, value);
                    value = trim(value);
                    if (key.empty() || value.empty()) { send_line("ERROR: APPEND requires key and value"); continue; }
                    auto result = store->append(key, value);
                    if (result) { send_line(to_string(*result)); } else { send_line("ERROR"); }
                } else if (cmdu == "EXPIRE") {
                    string key; int seconds;
                    if (!(iss >> key) || !(iss >> seconds)) { send_line("ERROR: EXPIRE requires key and seconds"); continue; }
                    if (store->expire(key, seconds)) { send_line("1"); } else { send_line("0"); }
                } else if (cmdu == "TTL") {
                    string key;
                    if (!(iss >> key)) { send_line("ERROR: TTL requires a key"); continue; }
                    send_line(to_string(store->ttl(key)));
                } else if (cmdu == "EXISTS") {
                    string key;
                    if (!(iss >> key)) { send_line("ERROR: EXISTS requires a key"); continue; }
                    send_line(store->exists(key) ? "1" : "0");
                } else if (cmdu == "STRLEN") {
                    string key;
                    if (!(iss >> key)) { send_line("ERROR: STRLEN requires a key"); continue; }
                    auto result = store->strlen(key);
                    if (result) { send_line(to_string(*result)); } else { send_line("0"); }
                } else if (cmdu == "GETSET") {
                    string key, value;
                    iss >> key;
                    getline(iss, value);
                    value = trim(value);
                    if (key.empty() || value.empty()) { send_line("ERROR: GETSET requires key and value"); continue; }
                    auto result = store->getset(key, value);
                    if (result) { send_line(*result); } else { send_line("(nil)"); }
                } else if (cmdu == "RENAME") {
                    string old_key, new_key;
                    if (!(iss >> old_key) || !(iss >> new_key)) { send_line("ERROR: RENAME requires oldkey and newkey"); continue; }
                    if (store->rename(old_key, new_key)) { send_line("OK"); } else { send_line("ERROR: No such key"); }
                } else if (cmdu == "STATS") {
                    send_line(store->stats());
                } else if (cmdu == "SAVE") {
                    string path; if (!(iss >> path)) { send_line("ERROR: SAVE needs path"); continue; }
                    if (store->save_snapshot_text(path)) send_line("SAVED"); else send_line("SAVE FAILED");
                } else if (cmdu == "COMPACT") {
                    if (store->perform_compaction()) send_line("OK"); else send_line("ERROR");
                } else if (cmdu == "HELP") {
                    // QCSIDM_SRS_105: Provide CLI help command
                    send_line("Commands: AUTH | MULTI | EXEC | DISCARD | PUT | GET | DEL | INCR | DECR | APPEND | EXPIRE | TTL | EXISTS | STRLEN | GETSET | RENAME | STATS | HELP | EXIT");
                } else {
                    // QCSIDM_SRS_071: Return error for invalid command
                    send_line("ERROR: Unknown command");
                }
            }
        }
    }
    close(client_fd);
}

void tcp_acceptor(int port, KVStore *store, atomic<bool> &stop_flag) {
    int listen_fd = make_listen_socket(port);
    if (listen_fd < 0) {
        cerr << "Failed to create listen socket on port " << port << "\n";
        return;
    }
    cerr << "TCP server listening on port " << port << "\n";
    while (!stop_flag) {
        int fd = accept(listen_fd, nullptr, nullptr);
        if (fd < 0) {
            if (errno == EINTR) continue;
            break;
        }
        thread t(client_thread_fn, fd, store);
        t.detach();
    }
    close(listen_fd);
}

int main(int argc, char **argv) {
    string wal = "kvstore.wal";
    string snapshot = "snapshot.dat";
    size_t max_entries = 10000;
    int flush_ms = 200;
    int compact_ms = 60000;
    bool verbose = false;
    int port = 0;
    string requirepass = "";
    for (int i=1;i<argc;i++){
        string a = argv[i];
        if (a=="--wal" && i+1<argc) wal = argv[++i];
        else if (a=="--snapshot" && i+1<argc) snapshot = argv[++i];
        else if (a=="--max" && i+1<argc) max_entries = stoul(argv[++i]);
        else if (a=="--flush-ms" && i+1<argc) flush_ms = stoi(argv[++i]);
        else if (a=="--compact-ms" && i+1<argc) compact_ms = stoi(argv[++i]);
        else if (a=="--verbose") verbose = true;
        else if (a=="--port" && i+1<argc) port = stoi(argv[++i]);
        else if (a=="--requirepass" && i+1<argc) requirepass = argv[++i];
        else if (a == "--help") {
            cout << "KVStore - A persistent key-value store.\n\n"
                 << "Usage: " << argv[0] << " [options]\n\n"
                 << "Options:\n"
                 << "  --port <p>           Port to listen on for TCP connections.\n"
                 << "  --requirepass <pass> Require clients to authenticate with AUTH command.\n"
                 << "  --wal <path>         Path to the Write-Ahead Log file (default: kvstore.wal).\n"
                 << "  --snapshot <path>    Path to the snapshot file (default: snapshot.dat).\n"
                 << "  --max <n>            Maximum number of entries in the store (default: 10000).\n"
                 << "  --flush-ms <ms>      How often to flush the WAL to disk in ms (default: 200).\n"
                 << "  --compact-ms <ms>    How often to run compaction in ms (default: 60000).\n"
                 << "  --verbose            Enable verbose logging.\n"
                 << "  --help               Show this help message.\n";
            return 0;
        }
    }

    cout << "KVStore starting. WAL: " << wal << ", snapshot: " << snapshot << ", max_entries=" << max_entries << "\n";
    KVStore store(wal, snapshot, max_entries, flush_ms, compact_ms, verbose, requirepass);
    atomic<bool> stop_tcp{false};
    thread acceptor;
    if (port > 0) {
        acceptor = thread(tcp_acceptor, port, &store, std::ref(stop_tcp));
    }

    cout << "Local REPL ready. For a list of commands, type HELP.\n";
    string line;
    while (true) {
        cout << "> " << flush;
        if (!getline(cin, line)) break;
        string trimmed = trim(line);
        if (trimmed.empty()) continue;
        istringstream iss(trimmed);
        string cmd; iss >> cmd;
        string cmdu = to_upper(cmd);
        if (cmdu == "EXIT" || cmdu == "QUIT") {
            if (port>0) { stop_tcp = true; shutdown(0, SHUT_RD); }
            break;
        } else if (cmdu == "PUT") {
            string key, value;
            iss >> key;
            getline(iss, value);
            value = trim(value);
            if (key.empty() || value.empty()) { cout << "ERROR: PUT requires a key and a value\n"; continue; }
            store.put(key, value);
            cout << "OK\n";
        } else if (cmdu == "GET") {
            string key; if (!(iss >> key)) { cout << "ERROR: GET needs a key\n"; continue; }
            string v; if (store.get(key, v)) cout << v << "\n"; else cout << "NOT FOUND\n";
        } else if (cmdu == "DEL") {
            string key; if (!(iss >> key)) { cout << "ERROR: DEL needs a key\n"; continue; }
            if (store.del(key)) cout << "OK\n"; else cout << "NOT FOUND\n";
        } else if (cmdu == "INCR") {
            string key; if (!(iss >> key)) { cout << "ERROR: INCR requires a key\n"; continue; }
            auto result = store.incr(key);
            if (result) { cout << *result << "\n"; } else { cout << "ERROR: Value is not a valid integer\n"; }
        } else if (cmdu == "DECR") {
            string key; if (!(iss >> key)) { cout << "ERROR: DECR requires a key\n"; continue; }
            auto result = store.decr(key);
            if (result) { cout << *result << "\n"; } else { cout << "ERROR: Value is not a valid integer\n"; }
        } else if (cmdu == "APPEND") {
            string key, value;
            iss >> key;
            getline(iss, value);
            value = trim(value);
            if (key.empty() || value.empty()) { cout << "ERROR: APPEND requires key and value\n"; continue; }
            auto result = store.append(key, value);
            if (result) { cout << *result << "\n"; } else { cout << "ERROR\n"; }
        } else if (cmdu == "EXPIRE") {
            string key; int seconds;
            if (!(iss >> key) || !(iss >> seconds)) { cout << "ERROR: EXPIRE requires key and seconds\n"; continue; }
            if (store.expire(key, seconds)) { cout << "1\n"; } else { cout << "0\n"; }
        } else if (cmdu == "TTL") {
            string key;
            if (!(iss >> key)) { cout << "ERROR: TTL requires a key\n"; continue; }
            cout << store.ttl(key) << "\n";
        } else if (cmdu == "EXISTS") {
            string key;
            if (!(iss >> key)) { cout << "ERROR: EXISTS requires a key\n"; continue; }
            cout << (store.exists(key) ? "1" : "0") << "\n";
        } else if (cmdu == "STRLEN") {
            string key;
            if (!(iss >> key)) { cout << "ERROR: STRLEN requires a key\n"; continue; }
            auto result = store.strlen(key);
            if (result) { cout << *result << "\n"; } else { cout << "0\n"; }
        } else if (cmdu == "GETSET") {
            string key, value;
            iss >> key;
            getline(iss, value);
            value = trim(value);
            if (key.empty() || value.empty()) { cout << "ERROR: GETSET requires key and value\n"; continue; }
            auto result = store.getset(key, value);
            if (result) { cout << *result << "\n"; } else { cout << "(nil)\n"; }
        } else if (cmdu == "RENAME") {
            string old_key, new_key;
            if (!(iss >> old_key) || !(iss >> new_key)) { cout << "ERROR: RENAME requires oldkey and newkey\n"; continue; }
            if (store.rename(old_key, new_key)) { cout << "OK\n"; } else { cout << "ERROR: No such key\n"; }
        } else if (cmdu == "STATS") {
            cout << store.stats() << "\n";
        } else if (cmdu == "SAVE") {
            string path; if (!(iss >> path)) { cout << "ERROR: SAVE needs path\n"; continue; }
            if (store.save_snapshot_text(path)) cout << "SAVED\n"; else cout << "SAVE FAILED\n";
        } else if (cmdu == "COMPACT") {
            if (store.perform_compaction()) cout << "OK\n"; else cout << "ERROR\n";
        } else if (cmdu == "HELP") {
            cout << "Commands: AUTH | MULTI | EXEC | DISCARD | PUT | GET | DEL | INCR | DECR | APPEND | EXPIRE | TTL | EXISTS | STRLEN | GETSET | RENAME | STATS | HELP | EXIT\n";
        } else {
            cout << "Unknown command\n";
        }
    }

    if (port>0) {
        stop_tcp = true;
        if (acceptor.joinable()) acceptor.join();
    }
    store.flush_wal_now();
    cout << "Exiting cleanly\n";
    return 0;
}