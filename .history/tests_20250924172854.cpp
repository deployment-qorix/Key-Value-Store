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
TEST(KVStoreTest, Transaction) { /* ... */ }
TEST(KVStoreTest, Exists) { /* ... */ }

TEST(KVStoreTest, Strlen) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    
    auto r1 = store.strlen("mykey");
    ASSERT_FALSE(r1.has_value());

    store.put("mykey", "Hello World");
    auto r2 = store.strlen("mykey");
    ASSERT_TRUE(r2.has_value());
    ASSERT_EQ(*r2, 11);

    store.put("empty", "");
    auto r3 = store.strlen("empty");
    ASSERT_TRUE(r3.has_value());
    ASSERT_EQ(*r3, 0);
}

TEST(KVStoreTest, GetsetAndRename) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;
    auto r1 = store.getset("mykey", "hello");
    ASSERT_FALSE(r1.has_value());
    ASSERT_TRUE(store.get("mykey", value));
    ASSERT_EQ(value, "hello");
    auto r2 = store.getset("mykey", "world");
    ASSERT_TRUE(r2.has_value());
    ASSERT_EQ(*r2, "hello");
    ASSERT_TRUE(store.get("mykey", value));
    ASSERT_EQ(value, "world");
    ASSERT_TRUE(store.rename("mykey", "newkey"));
    ASSERT_FALSE(store.exists("mykey"));
    ASSERT_TRUE(store.exists("newkey"));
    ASSERT_TRUE(store.get("newkey", value));
    ASSERT_EQ(value, "world");
    ASSERT_FALSE(store.rename("nonexistent", "anotherkey"));
}