#include <iostream>
#include <string>
#include <vector>
// ... (all includes) ...
#include "kvstore.h"

// ... (all helper functions) ...

void client_thread_fn(int client_fd, KVStore *store) {
    // ... (inside command loop) ...
            } else if (cmdu == "EXISTS") {
                // ...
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
            } else if (cmdu == "HELP") {
                send_line("...| EXISTS | STRLEN | GETSET | RENAME | HELP | ...");
            } //...
}

// ... (main function REPL updated similarly) ...