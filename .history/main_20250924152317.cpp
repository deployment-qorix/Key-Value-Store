// ... (includes and existing 7 tests) ...

TEST(KVStoreTest, Transaction) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;

    // A transaction is a vector of command strings
    vector<string> commands = {
        "INCR counter",
        "INCR counter",
        "PUT msg hello"
    };

    // Execute the transaction
    vector<string> results = store.execute_transaction(commands);

    // Check the results
    ASSERT_EQ(results.size(), 3);
    ASSERT_EQ(results[0], "1");
    ASSERT_EQ(results[1], "2");
    ASSERT_EQ(results[2], "OK");

    // Verify the final state of the database
    ASSERT_TRUE(store.get("counter", value));
    ASSERT_EQ(value, "2");
    ASSERT_TRUE(store.get("msg", value));
    ASSERT_EQ(value, "hello");
}