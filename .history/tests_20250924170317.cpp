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
TEST(KVStoreTest, Strlen) { /* ... */ }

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
}// ... (includes and previous 11 tests) ...

TEST(KVStoreTest, ExpirationPersistence) {
    unlink("test.wal"); unlink("test.dat");
    {
        KVStore store("test.wal", "test.dat", 10000, 0, 0);
        store.put("mykey", "value");
        store.expire("mykey", 100);
        store.flush_wal_now();
    }
    
    KVStore recovery_store("test.wal", "test.dat", 10000, 0, 0);
    
    ASSERT_TRUE(recovery_store.ttl("mykey") > 90);
    ASSERT_TRUE(recovery_store.ttl("mykey") <= 100);
}