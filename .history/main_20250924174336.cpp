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

// ... (all helper functions) ...

void client_thread_fn(int client_fd, KVStore *store) {
    // ... (full function body with all commands including STRLEN, GETSET, and RENAME) ...
}

void tcp_acceptor(int port, KVStore *store, atomic<bool> &stop_flag) { /*...*/ }

int main(int argc, char **argv) {
    // ... (full main function body with all commands including STRLEN, GETSET, and RENAME) ...
}