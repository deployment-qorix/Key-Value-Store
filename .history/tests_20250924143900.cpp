#include "gtest/gtest.h"
#include "kvstore.h"
#include <unistd.h> // For the unlink function

// This test verifies basic put and get functionality.
TEST(KVStoreTest, BasicPutAndGet) {
    unlink("test.wal");
    unlink("test.dat");
    // Create store with threads disabled (flush_ms=0, compact_ms=0)
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;

    ASSERT_TRUE(store.put("key1", "value1"));
    ASSERT_TRUE(store.get("key1", value));
    ASSERT_EQ(value, "value1");
    ASSERT_FALSE(store.get("nonexistent_key", value));
}

// This test verifies that the DEL command works correctly.
TEST(KVStoreTest, Deletion) {
    unlink("test.wal");
    unlink("test.dat");
    // Create store with threads disabled
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;

    store.put("key1", "value1");
    ASSERT_TRUE(store.get("key1", value));
    ASSERT_TRUE(store.del("key1"));
    ASSERT_FALSE(store.get("key1", value));
    ASSERT_FALSE(store.del("nonexistent_key"));
}

// This test verifies that data survives a shutdown and restart.
TEST(KVStoreTest, Persistence) {
    unlink("test.wal");
    unlink("test.dat");
    {
        // Create store with threads disabled
        KVStore store("test.wal", "test.dat", 10000, 0, 0);
        store.put("persist_key", "it_survived");
        // Manually flush the WAL since the background thread is off
        store.flush_wal_now();
    } // The 'store' object is destroyed here

    // Create a NEW store instance. Threads are disabled here too.
    KVStore recovery_store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;
    ASSERT_TRUE(recovery_store.get("persist_key", value));
    ASSERT_EQ(value, "it_survived");
}

// This test verifies that the LRU eviction policy works correctly.
TEST(KVStoreTest, LruEviction) {
    unlink("test.wal");
    unlink("test.dat");
    // Create store with threads disabled and a max size of 3
    KVStore store("test.wal", "test.dat", 3, 0, 0);
    std::string value;

    store.put("a", "1");
    store.put("b", "2");
    store.put("c", "3");
    store.get("a", value); // Access "a" to make it most recently used
    store.put("d", "4"); // This should evict "b"

    ASSERT_FALSE(store.get("b", value)); // Verify "b" was evicted
    ASSERT_TRUE(store.get("a", value));
    ASSERT_TRUE(store.get("c", value));
    ASSERT_TRUE(store.get("d", value));
}

// NEW: This test verifies the new INCR command.
TEST(KVStoreTest, Increment) {
    unlink("test.wal");
    unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    
    // Test 1: INCR on a non-existent key should create it with value 1.
    auto r1 = store.incr("counter");
    ASSERT_TRUE(r1.has_value());
    ASSERT_EQ(*r1, 1);

    // Test 2: INCR again on the same key.
    auto r2 = store.incr("counter");
    ASSERT_TRUE(r2.has_value());
    ASSERT_EQ(*r2, 2);

    // Test 3: Set a key to a non-integer value.
    store.put("non-int", "hello");
    
    // Test 4: INCR on a non-integer value should fail.
    auto r3 = store.incr("non-int");
    ASSERT_FALSE(r3.has_value());
}
TEST(KVStoreTest, DecrementAndAppend) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);

    store.put("counter", "10");
    auto r1 = store.decr("counter");
    ASSERT_TRUE(r1.has_value());
    ASSERT_EQ(*r1, 9);

    store.put("mykey", "Hello");
    auto r2 = store.append("mykey", " World");
    ASSERT_TRUE(r2.has_value());
    ASSERT_EQ(*r2, 11);

    string value;
    store.get("mykey", value);
    ASSERT_EQ(value, "Hello World");
}