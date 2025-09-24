#include "gtest/gtest.h"
#include "kvstore.h"
#include <unistd.h> // For the unlink function

// This test verifies basic put and get functionality.
TEST(KVStoreTest, BasicPutAndGet) {
    // Clean up files from previous test runs
    unlink("test.wal");
    unlink("test.dat");

    // Create a store instance for this test
    KVStore store("test.wal", "test.dat");
    std::string value;

    // Test 1: Put a new key
    ASSERT_TRUE(store.put("key1", "value1"));

    // Test 2: Get the key back and check its value
    ASSERT_TRUE(store.get("key1", value));
    ASSERT_EQ(value, "value1");

    // Test 3: Getting a key that doesn't exist should fail
    ASSERT_FALSE(store.get("nonexistent_key", value));
}

// This test verifies that the DEL command works correctly.
TEST(KVStoreTest, Deletion) {
    unlink("test.wal");
    unlink("test.dat");
    KVStore store("test.wal", "test.dat");
    std::string value;

    store.put("key1", "value1");
    ASSERT_TRUE(store.get("key1", value)); // Ensure it's there first

    // Test that deleting an existing key returns true
    ASSERT_TRUE(store.del("key1"));

    // Test that the key is actually gone
    ASSERT_FALSE(store.get("key1", value));

    // Test that deleting a non-existent key returns false
    ASSERT_FALSE(store.del("nonexistent_key"));
}

// This test verifies that data survives a shutdown and restart.
TEST(KVStoreTest, Persistence) {
    unlink("test.wal");
    unlink("test.dat");

    // Phase 1: Create a store, add data, and then destroy it.
    // The destructor ensures the WAL is flushed to disk.
    {
        KVStore store("test.wal", "test.dat");
        store.put("persist_key", "it_survived");
    } // The 'store' object is destroyed here

    // Phase 2: Create a NEW store instance using the same files.
    KVStore recovery_store("test.wal", "test.dat");
    std::string value;

    // Check if the data was recovered by replaying the WAL on startup.
    ASSERT_TRUE(recovery_store.get("persist_key", value));
    ASSERT_EQ(value, "it_survived");
}

// This test verifies that the LRU eviction policy works correctly.
TEST(KVStoreTest, LruEviction) {
    unlink("test.wal");
    unlink("test.dat");
    // Create a store with a very small max size of 3 to make testing easy.
    KVStore store("test.wal", "test.dat", 3);
    std::string value;

    store.put("a", "1"); // Current state: [a]
    store.put("b", "2"); // Current state: [b, a]
    store.put("c", "3"); // Current state: [c, b, a] -- The store is now full.

    // Access "a". This should make "a" the most recently used item.
    store.get("a", value); // Current state: [a, c, b]

    // Add a new key, "d". This should force an eviction.
    // The least recently used item is now "b", so it should be removed.
    store.put("d", "4"); // Current state: [d, a, c]

    // Verify that the least recently used key ("b") was evicted.
    ASSERT_FALSE(store.get("b", value)); // FIXED: Stray hyphen removed

    // Verify that all other keys are still present.
    ASSERT_TRUE(store.get("a", value));
    ASSERT_TRUE(store.get("c", value));
    ASSERT_TRUE(store.get("d", value));
}