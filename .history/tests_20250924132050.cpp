#include "gtest/gtest.h"
#include "kvstore.h"
#include <unistd.h> // For the unlink function

// This is a test "suite" for our KVStore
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

// We will add more tests here later