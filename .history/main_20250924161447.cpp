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

static bool write_all(int fd, const void *buf, size_t n) { /*...*/ }
static inline string trim(const string &s) { /*...*/ }
static inline string to_upper(string s) { /*...*/ }
static int make_listen_socket(int port, int backlog=16) { /*...*/ }

void client_thread_fn(int client_fd, KVStore *store) {
    // ... (full function body with transaction and auth logic) ...
}

void tcp_acceptor(int port, KVStore *store, atomic<bool> &stop_flag) { /*...*/ }

int main(int argc, char **argv) {
    // ... (full main function body with arg parsing and REPL) ...
}