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

    // NEW: State for this specific client connection to handle transactions
    struct ClientState {
        bool in_transaction = false;
        vector<string> command_queue;
    };
    ClientState state;

    send_line("Welcome to KVStore. For a list of commands, type HELP.");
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

            // --- TRANSACTION LOGIC ---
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
                // --- NORMAL COMMAND PROCESSING ---
                if (cmdu == "MULTI") {
                    state.in_transaction = true;
                    send_line("OK");
                } else if (cmdu == "EXIT" || cmdu == "QUIT") {
                    send_line("BYE");
                    close(client_fd);
                    return;
                } else if (cmdu == "PUT") {
                    string key, value;
                    if (!(iss >> key) || !(iss >> value)) { send_line("ERROR: PUT requires key and value"); continue; }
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
                    if (!(iss >> key) || !(iss >> value)) { send_line("ERROR: APPEND requires key and value"); continue; }
                    auto result = store->append(key, value);
                    if (result) { send_line(to_string(*result)); } else { send_line("ERROR"); }
                } else if (cmdu == "EXPIRE") {
                    string key; int seconds;
                    if (!(iss >> key) || !(iss >> seconds)) { send_line("ERROR: EXPIRE requires key and seconds"); continue; }
                    if (store->expire(key, seconds)) { send_line("1"); } else { send_line("0"); }
                } else if (cmdu == "TTL") {
                    string key; if (!(iss >> key)) { send_line("ERROR: TTL requires a key"); continue; }
                    send_line(to_string(store->ttl(key)));
                } else if (cmdu == "STATS") {
                    send_line(store->stats());
                } else if (cmdu == "SAVE") {
                    string path; if (!(iss >> path)) { send_line("ERROR: SAVE needs path"); continue; }
                    if (store->save_snapshot_text(path)) send_line("SAVED"); else send_line("SAVE FAILED");
                } else if (cmdu == "COMPACT") {
                    if (store->perform_compaction()) send_line("OK"); else send_line("ERROR");
                } else if (cmdu == "HELP") {
                    send_line("Commands: MULTI | EXEC | DISCARD | PUT | GET | DEL | INCR | DECR | APPEND | EXPIRE | TTL | STATS | HELP | EXIT");
                } else {
                    send_line("ERROR: Unknown command");
                }
            }
        }
    }
    close(client_fd);
}

// Server acceptor thread - NO CHANGES
void tcp_acceptor(int port, KVStore *store, atomic<bool> &stop_flag) {
    // ...
}

// main function - NO CHANGES TO REPL
// (Transactions are a client-connection-specific feature)
int main(int argc, char **argv) {
    // ...
}