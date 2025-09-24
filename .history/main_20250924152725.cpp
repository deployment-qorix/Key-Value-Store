// ... (includes and helpers) ...
void client_thread_fn(int client_fd, KVStore *store) {
    auto send_line = [&](const string &s){ /*...*/ };
    
    struct ClientState {
        bool in_transaction = false;
        vector<string> command_queue;
    };
    ClientState state;
    send_line("Welcome to KVStore. For a list of commands, type HELP.");
    // ... (buffer setup) ...
    while (true) {
        // ... (read from socket) ...
        while (true) {
            // ... (get a line) ...
            string cmdu = to_upper(cmd);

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
                if (cmdu == "MULTI") {
                    state.in_transaction = true;
                    send_line("OK");
                } else if (cmdu == "HELP") {
                    send_line("Commands: MULTI | EXEC | DISCARD | PUT | GET | DEL | INCR | DECR | APPEND | EXPIRE | TTL | STATS | HELP | EXIT");
                }
                // ... (rest of the normal if/else if command chain) ...
            }
        }
    }
    close(client_fd);
}
// ... (rest of main.cpp is the same) ...