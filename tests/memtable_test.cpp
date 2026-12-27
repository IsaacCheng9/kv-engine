#include "memtable.hpp"
#include <gtest/gtest.h>
#include <string>

namespace kv {

namespace {

TEST(MemtableTest, PutAndGetMatchesInsertedValues) {
  Memtable memtable;
  memtable.put("key1", "value1");
  memtable.put("key2", "value2");
  EXPECT_EQ(memtable.get("key1"), std::string("value1"));
  EXPECT_EQ(memtable.get("key2"), std::string("value2"));
}

TEST(MemtableTest, GetReturnsNulloptForMissingKeys) {
  Memtable memtable;
  EXPECT_EQ(memtable.get("nonexistent"), std::nullopt);
}

TEST(MemtableTest, PutOverwritesExistingValue) {
  Memtable memtable;
  memtable.put("key1", "value1");
  EXPECT_EQ(memtable.get("key1"), std::string("value1"));
  memtable.put("key1", "new_value");
  EXPECT_EQ(memtable.get("key1"), std::string("new_value"));
}

TEST(MemtableTest, RemoveInsertsNulloptForKey) {
  Memtable memtable;
  memtable.put("key1", "value1");
  memtable.remove("key1");
  EXPECT_EQ(memtable.get("key1"), std::nullopt);
}

TEST(MemtableTest, IteratorYieldsKeysInSortedOrder) {
  Memtable memtable;
  memtable.put("cherry", "value1");
  memtable.put("apple", "value2");
  memtable.put("banana", "value3");
  auto iterator = memtable.begin();
  EXPECT_EQ(iterator->first, "apple");
  EXPECT_EQ(iterator->second, std::optional<std::string>("value2"));
  ++iterator;
  EXPECT_EQ(iterator->first, "banana");
  EXPECT_EQ(iterator->second, std::optional<std::string>("value3"));
  ++iterator;
  EXPECT_EQ(iterator->first, "cherry");
  EXPECT_EQ(iterator->second, std::optional<std::string>("value1"));
  ++iterator;
  EXPECT_EQ(iterator, memtable.end());
}

TEST(MemtableTest, IsFullReturnsTrueWhenSizeExceedsMax) {
  Memtable memtable(10);
  memtable.put("key1", "value1"); // 10 bytes
  EXPECT_TRUE(memtable.is_full());
}

TEST(MemtableTest, IsFullReturnsFalseWhenSizeIsBelowMax) {
  Memtable memtable(11);
  memtable.put("key1", "value1"); // 10 bytes
  EXPECT_FALSE(memtable.is_full());
}

TEST(MemtableTest, ClearRemovesAllEntries) {
  Memtable memtable;
  memtable.put("key1", "value1");
  memtable.put("key2", "value2");
  memtable.clear();
  EXPECT_EQ(memtable.size(), 0);
  EXPECT_FALSE(memtable.get("key1").has_value());
  EXPECT_FALSE(memtable.get("key2").has_value());
}

// The lookup() tests check the outer optional (is there an entry?) and the
// inner optional (is it a live value?) separately. Comparing the whole result
// with std::nullopt would only check the outer one.
TEST(MemtableTest, LookupReportsMissingForUnknownKey) {
  Memtable memtable;
  memtable.put("key1", "value1");
  EXPECT_FALSE(memtable.lookup("nonexistent").has_value());
}

TEST(MemtableTest, LookupReportsValueForLiveKey) {
  Memtable memtable;
  memtable.put("key1", "value1");
  const auto result = memtable.lookup("key1");
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(result->has_value());
  EXPECT_EQ(**result, "value1");
}

TEST(MemtableTest, LookupReportsTombstoneForRemovedKey) {
  Memtable memtable;
  memtable.put("key1", "value1");
  memtable.remove("key1");
  const auto result = memtable.lookup("key1");
  ASSERT_TRUE(result.has_value());
  EXPECT_FALSE(result->has_value());
}

TEST(MemtableTest, LookupReportsTombstoneForRemovedKeyNeverInserted) {
  // The key may still live in an older SSTable, so removing it must leave a
  // tombstone even though the memtable has never seen it.
  Memtable memtable;
  memtable.remove("key1");
  const auto result = memtable.lookup("key1");
  ASSERT_TRUE(result.has_value());
  EXPECT_FALSE(result->has_value());
}

TEST(MemtableTest, LookupReportsValueForKeyPutAfterTombstone) {
  Memtable memtable;
  memtable.put("key1", "value1");
  memtable.remove("key1");
  memtable.put("key1", "value2");
  const auto result = memtable.lookup("key1");
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(result->has_value());
  EXPECT_EQ(**result, "value2");
}

TEST(MemtableTest, LookupReportsValueForEmptyString) {
  Memtable memtable;
  memtable.put("key1", "");
  const auto result = memtable.lookup("key1");
  ASSERT_TRUE(result.has_value());
  ASSERT_TRUE(result->has_value());
  EXPECT_EQ(**result, "");
}

TEST(MemtableTest, LookupReportsMissingAfterClear) {
  Memtable memtable;
  memtable.put("key1", "value1");
  memtable.remove("key2");
  memtable.clear();
  EXPECT_FALSE(memtable.lookup("key1").has_value());
  EXPECT_FALSE(memtable.lookup("key2").has_value());
}
} // namespace
} // namespace kv
