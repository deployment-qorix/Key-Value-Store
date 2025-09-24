// -------- INCLUDES --------
#include <iostream>
#include <string>
#include <vector>
#include <sstream>
#include <thread>
#include <atomic>
#include <csignal>
#include <cstring>

// For networking
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

// Include our own KVStore class definition
#include "kvstore.h"

// -------- HELPER FUNCTIONS --------
// These helpers were left behind in the old file, let's move them here.
static bool write_all(int fd, const void *buf, size_t n) {
    const char *p = (const char*)buf;
    size_t off = 0;
    while (off < n) {
        ssize_t w = ::write(fd, p + off, n - off);
        if (w <= 0) {
            if (errno == EINTR) continue;
            return false;
        }
        off += (size_t)w;
    }
    return true;
}

// ... the rest of your main.cpp file starts here ...
// static inline string trim(const string &s) { ...
static inline string trim(const string &s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    if (a==string::npos) return "";
    size_t b = s.find_last_not_of(" \t\r\n");
    return s.substr(a, b-a+1);
}
static inline string to_upper(string s){ for(auto &c:s) c = toupper((unsigned char)c); return s; }

// ---------- Global shutdown / pointers ----------
static atomic<bool> global_shutdown{false};
static KVStore *g_store = nullptr;

// ---------- TCP server helpers ----------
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

// Each client gets its own thread
void client_thread_fn(int client_fd, KVStore *store) {
    auto send_line = [&](const string &s){
        string out = s + "\n";
        write_all(client_fd, out.data(), out.size());
    };
    send_line("Welcome to KVStore. Commands: PUT <key> <value> | GET <key> | DEL <key> | STATS | SAVE <path> | EXIT");
    string buf;
    const int BUFSZ = 4096;
    vector<char> rbuf(BUFSZ);
    while (true) {
        // read a line (simple)
        ssize_t n = recv(client_fd, rbuf.data(), BUFSZ-1, 0);
        if (n <= 0) break;
        rbuf[n] = 0;
        buf.append(rbuf.data(), (size_t)n);
        // process each newline-terminated line
        while (true) {
            auto pos = buf.find('\n');
            if (pos == string::npos) break;
            string line = buf.substr(0, pos);
            buf.erase(0, pos+1);
            line = trim(line);
            if (line.empty()) continue;
            // parse token
            istringstream iss(line);
            string cmd; iss >> cmd;
            string cmdu = to_upper(cmd);
            if (cmdu == "EXIT" || cmdu == "QUIT") {
                send_line("BYE");
                close(client_fd);
                return;
            } else if (cmdu == "PUT") {
                string key;
                if (!(iss >> key)) { send_line("ERROR: PUT needs key and value"); continue; }
                // find key position in original line to capture value
                size_t p = line.find(key);
                if (p == string::npos) { send_line("ERROR parsing key"); continue; }
                size_t valpos = p + key.size();
                if (valpos < line.size() && line[valpos] == ' ') ++valpos;
                string value = "";
                if (valpos < line.size()) value = line.substr(valpos);
                store->put(key, value);
                send_line("OK");
            } else if (cmdu == "GET") {
                string key; if (!(iss >> key)) { send_line("ERROR: GET needs key"); continue; }
                string value;
                if (store->get(key, value)) send_line(value); else send_line("NOT FOUND");
            } else if (cmdu == "DEL") {
                string key; if (!(iss >> key)) { send_line("ERROR: DEL needs key"); continue; }
                if (store->del(key)) send_line("OK"); else send_line("NOT FOUND");
            } else if (cmdu == "STATS") {
                send_line(store->stats());
            } else if (cmdu == "SAVE") {
                string path; if (!(iss >> path)) { send_line("ERROR: SAVE needs path"); continue; }
                if (store->save_snapshot(path)) send_line("SAVED"); else send_line("SAVE FAILED");
            } else {
                send_line("ERROR: Unknown command");
            }
        }
    }
    close(client_fd);
}

// Server acceptor thread
void tcp_acceptor(int port, KVStore *store, atomic<bool> &stop_flag) {
    int listen_fd = make_listen_socket(port);
    if (listen_fd < 0) {
        cerr << "Failed to create listen socket on port " << port << "\n";
        return;
    }
    cerr << "TCP server listening on port " << port << "\n";
    vector<thread> clients;
    while (!stop_flag) {
        sockaddr_in cli_addr;
        socklen_t clen = sizeof(cli_addr);
        int fd = accept(listen_fd, (sockaddr*)&cli_addr, &clen);
        if (fd < 0) {
            if (errno == EINTR) continue;
            break;
        }
        // spawn client thread
        clients.emplace_back(client_thread_fn, fd, store);
        // detach short-lived threads to avoid heavy join logic (safe for demo)
        clients.back().detach();
    }
    close(listen_fd);
    // leave client threads to finish (detached)
}

// ---------- main ----------
int main(int argc, char **argv) {
    string wal = "kvstore.wal";
    size_t max_entries = 10000;
    int flush_ms = 200;
    bool verbose = false;
    int port = 0; // 0 = no TCP
    for (int i=1;i<argc;i++){
        string a = argv[i];
        if (a=="--wal" && i+1<argc) wal = argv[++i];
        else if (a=="--max" && i+1<argc) max_entries = stoul(argv[++i]);
        else if (a=="--flush-ms" && i+1<argc) flush_ms = stoi(argv[++i]);
        else if (a=="--verbose") verbose = true;
        else if (a=="--port" && i+1<argc) port = stoi(argv[++i]);
        else if (a=="--help") { cout << "Usage: " << argv[0] << " [--wal PATH] [--max N] [--flush-ms MS] [--port P] [--verbose]\n"; return 0; }
    }

    cout << "KVStore starting. WAL: " << wal << ", max_entries=" << max_entries
         << ", flush-ms=" << flush_ms << (verbose ? ", verbose" : "") << (port? ", tcp-port="+to_string(port): "") << "\n";

    KVStore store(wal, max_entries, flush_ms, verbose);
    g_store = &store;

    atomic<bool> stop_tcp{false};
    thread acceptor;
    if (port > 0) {
        acceptor = thread(tcp_acceptor, port, &store, std::ref(stop_tcp));
    }

    // Local REPL in main thread (optional, still available)
    cout << "Local REPL: type commands here. To use TCP, connect via: telnet localhost " << (port? to_string(port): "N/A") << "\n";
    cout << "Commands: PUT <key> <value> | GET <key> | DEL <key> | STATS | SAVE <path> | EXIT\n";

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
            // stop acceptor if running
            if (port>0) { stop_tcp = true; close(0); } // cause accept to break via signal if needed
            store.flush_wal_now();
            store.persist_counters();
            break;
        } else if (cmdu == "PUT") {
            string key; if (!(iss >> key)) { cout << "ERROR: PUT needs key and value\n"; continue; }
            size_t p = trimmed.find(key);
            if (p==string::npos) { cout << "ERROR parsing key\n"; continue; }
            size_t valpos = p + key.size();
            if (valpos < trimmed.size() && trimmed[valpos] == ' ') ++valpos;
            string value = "";
            if (valpos < trimmed.size()) value = trimmed.substr(valpos);
            store.put(key, value);
            cout << "OK\n";
        } else if (cmdu == "GET") {
            string key; if (!(iss >> key)) { cout << "ERROR: GET needs key\n"; continue; }
            string v; if (store.get(key, v)) cout << v << "\n"; else cout << "NOT FOUND\n";
        } else if (cmdu == "DEL") {
            string key; if (!(iss >> key)) { cout << "ERROR: DEL needs key\n"; continue; }
            if (store.del(key)) cout << "OK\n"; else cout << "NOT FOUND\n";
        } else if (cmdu == "STATS") {
            cout << store.stats() << "\n";
        } else if (cmdu == "SAVE") {
            string path; if (!(iss >> path)) { cout << "ERROR: SAVE needs path\n"; continue; }
            if (store.save_snapshot(path)) cout << "SAVED\n"; else cout << "SAVE FAILED\n";
        } else {
            cout << "Unknown command\n";
        }
    }

    if (port>0) {
        stop_tcp = true;
        if (acceptor.joinable()) acceptor.join();
    }
    store.flush_wal_now();
    store.persist_counters();
    cout << "Exiting cleanly\n";
    return 0;
}