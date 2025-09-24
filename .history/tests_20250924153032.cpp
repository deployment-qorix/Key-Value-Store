#include "gtest/gtest.h"
#include "kvstore.h"
#include <unistd.h>
#include <chrono>
#include <thread>

TEST(KVStoreTest, BasicPutAndGet) { /* ... */ }
TEST(KVStoreTest, Deletion) { /* ... */ }
TEST(KVStoreTest, Persistence) { /* ... */ }
TEST(KVStoreTest, LruEviction) { /* ... */ }
TEST(KVStoreTest, Increment) { /* ... */ }
TEST(KVStoreTest, DecrementAndAppend) { /* ... */ }
TEST(KVStoreTest, Expiration) { /* ... */ }

TEST(KVStoreTest, Transaction) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;

    vector<string> commands = { "INCR counter", "INCR counter", "PUT msg hello" };
    vector<string> results = store.execute_transaction(commands);

    ASSERT_EQ(results.size(), 3);
    ASSERT_EQ(results[0], "1");
    ASSERT_EQ(results[1], "2");
    ASSERT_EQ(results[2], "OK");

    ASSERT_TRUE(store.get("counter", value));
    ASSERT_EQ(value, "2");
    ASSERT_TRUE(store.get("msg", value));
    ASSERT_EQ(value, "hello");
}