// ... (includes and helpers) ...
void client_thread_fn(int client_fd, KVStore *store) {
    // ... (inside command processing loop) ...
            } else if (cmdu == "TTL") {
                string key;
                if (!(iss >> key)) { send_line("ERROR: TTL requires a key"); continue; }
                send_line(to_string(store->ttl(key)));
            } else if (cmdu == "EXISTS") { // NEW
                string key;
                if (!(iss >> key)) { send_line("ERROR: EXISTS requires a key"); continue; }
                send_line(store->exists(key) ? "1" : "0");
            } else if (cmdu == "STATS") {
                send_line(store->stats());
            } // ...
            // ... (update HELP string) ...
            } else if (cmdu == "HELP") {
                send_line("Commands: ... | TTL | EXISTS | STATS | ...");
            }
// ...
}

int main(int argc, char **argv) {
    // ... (inside REPL command processing loop) ...
            } else if (cmdu == "TTL") {
                string key;
                if (!(iss >> key)) { cout << "ERROR: TTL requires a key\n"; continue; }
                cout << store->ttl(key) << "\n";
            } else if (cmdu == "EXISTS") { // NEW
                string key;
                if (!(iss >> key)) { cout << "ERROR: EXISTS requires a key\n"; continue; }
                cout << (store->exists(key) ? "1" : "0") << "\n";
            } else if (cmdu == "STATS") {
                cout << store->stats() << "\n";
            } // ...
            // ... (update HELP string) ...
            } else if (cmdu == "HELP") {
                cout << "... | TTL | EXISTS | STATS | ...\n";
            }
}