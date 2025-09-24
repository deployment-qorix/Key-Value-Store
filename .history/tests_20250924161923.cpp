// ... (includes and previous 8 tests) ...

TEST(KVStoreTest, Exists) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    
    ASSERT_FALSE(store.exists("mykey"));
    
    store.put("mykey", "value");
    ASSERT_TRUE(store.exists("mykey"));
    
    store.del("mykey");
    ASSERT_FALSE(store.exists("mykey"));

    store.put("exp_key", "exp_val");
    store.expire("exp_key", 1);
    ASSERT_TRUE(store.exists("exp_key"));
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    ASSERT_FALSE(store.exists("exp_key"));
}