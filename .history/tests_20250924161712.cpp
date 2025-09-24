// ... (includes and previous 9 tests) ...

TEST(KVStoreTest, Strlen) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    
    // Test STRLEN on a non-existent key, should be 0
    auto r1 = store->strlen("mykey");
    ASSERT_FALSE(r1.has_value());

    store.put("mykey", "Hello World");
    auto r2 = store->strlen("mykey");
    ASSERT_TRUE(r2.has_value());
    ASSERT_EQ(*r2, 11);

    store.put("empty", "");
    auto r3 = store->strlen("empty");
    ASSERT_TRUE(r3.has_value());
    ASSERT_EQ(*r3, 0);
}