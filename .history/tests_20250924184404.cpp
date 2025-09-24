#include "gtest/gtest.h"
#include "kvstore.h"
#include <unistd.h>
#include <chrono>
#include <thread>
#include <vector>

// QCSIDM_SRS_091, QCSIDM_SRS_092: Unit test for GET/PUT operation
TEST(KVStoreTest, BasicPutAndGet) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;
    ASSERT_TRUE(store.put("key1", "value1"));
    ASSERT_TRUE(store.get("key1", value));
    ASSERT_EQ(value, "value1");
    ASSERT_FALSE(store.get("nonexistent_key", value));
}

// QCSIDM_SRS_093: Unit test for DEL operation
TEST(KVStoreTest, Deletion) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;
    store.put("key1", "value1");
    ASSERT_TRUE(store.get("key1", value));
    ASSERT_TRUE(store.del("key1"));
    ASSERT_FALSE(store.get("key1", value));
    ASSERT_FALSE(store.del("nonexistent_key"));
}

// QCSIDM_SRS_094, QCSIDM_SRS_100: Unit test for WAL recovery and consistency
TEST(KVStoreTest, Persistence) {
    unlink("test.wal"); unlink("test.dat");
    {
        KVStore store("test.wal", "test.dat", 10000, 0, 0);
        store.put("persist_key", "it_survived");
        store.flush_wal_now();
    }
    KVStore recovery_store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;
    ASSERT_TRUE(recovery_store.get("persist_key", value));
    ASSERT_EQ(value, "it_survived");
}

// QCSIDM_SRS_095: Unit test for LRU eviction
TEST(KVStoreTest, LruEviction) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 3, 0, 0);
    std::string value;
    store.put("a", "1");
    store.put("b", "2");
    store.put("c", "3");
    store.get("a", value);
    store.put("d", "4");
    ASSERT_FALSE(store.get("b", value));
    ASSERT_TRUE(store.get("a", value));
    ASSERT_TRUE(store.get("c", value));
    ASSERT_TRUE(store.get("d", value));
}

// QCSIDM_SRS_148: Unit tests for all extended string commands (INCR)
TEST(KVStoreTest, Increment) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    auto r1 = store.incr("counter");
    ASSERT_TRUE(r1.has_value());
    ASSERT_EQ(*r1, 1);
    auto r2 = store.incr("counter");
    ASSERT_TRUE(r2.has_value());
    ASSERT_EQ(*r2, 2);
    store.put("non-int", "hello");
    auto r3 = store.incr("non-int");
    ASSERT_FALSE(r3.has_value());
}

// QCSIDM_SRS_148: Unit tests for all extended string commands (DECR, APPEND)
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

// QCSIDM_SRS_138: Unit test for key expiration and TTL command
TEST(KVStoreTest, Expiration) {
    unlink("test.wal"); unlink("test.dat");
    KVStore store("test.wal", "test.dat", 10000, 0, 0);
    std::string value;
    store.put("mykey", "myvalue");
    ASSERT_EQ(store.ttl("mykey"), -1);
    store.expire("mykey", 1);
    ASSERT_TRUE(store.ttl("mykey") <= 1 && store.ttl("mykey") >= 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    ASSERT_EQ(store.ttl("mykey"), -2);
    ASSERT_FALSE(store.get("mykey", value));
}

// QCSIDM_SRS_119: Unit test for successful transaction execution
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

// QCSIDM_SRS_148: Unit tests for all extended string commands (EXISTS)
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

// QCSIDM_SRS_148: Unit tests for all extended string commands (STRLEN)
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

// QCSIDM_SRS_148, QCSIDM_SRS_171: Unit test for GETSET and RENAME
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

// QCSIDM_SRS_136: Expiration information must be saved in snapshots (tested via compaction)
// QCSIDM_SRS_137: EXPIRE commands must be written to the WAL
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