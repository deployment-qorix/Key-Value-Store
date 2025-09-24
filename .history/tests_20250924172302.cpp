#include "gtest/gtest.h"
#include "kvstore.h"
#include <unistd.h>
#include <chrono>
#include <thread>

// ... (previous 8 tests) ...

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