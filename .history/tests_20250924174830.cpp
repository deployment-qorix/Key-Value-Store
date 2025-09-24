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
TEST(KVStoreTest, GetsetAndRename) { /* ... */ }

TEST(KVStoreTest, ExpirationPersistence) {
    unlink("test.wal");
    unlink("test.dat");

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