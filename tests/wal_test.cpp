#include "memtable.hpp"
#include "test_utils.hpp"
#include "wal.hpp"
#include <array>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>

namespace kv {

namespace {

[[nodiscard]] std::string read_file(const std::string &path) {
  std::ifstream file(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(file), {}};
}

// Return the descriptor a WAL has open on `path`. Tests swap or close it to
// make real system calls fail, without a fault-injection hook in the WAL.
[[nodiscard]] int find_open_fd(const std::string &path) {
  struct stat target {};
  if (stat(path.c_str(), &target) == 0) {
    for (int fd = 0; fd < 1024; ++fd) {
      struct stat candidate {};
      if (fstat(fd, &candidate) == 0 && candidate.st_dev == target.st_dev &&
          candidate.st_ino == target.st_ino) {
        return fd;
      }
    }
  }
  throw std::runtime_error("No open descriptor for " + path);
}

// Two puts and a remove as they are laid out on disk: opcode, key length, key,
// value length and value for puts, CRC32. Integers are little-endian.
constexpr std::string_view golden_log{"\x01"
                                      "\x04\x00\x00\x00"
                                      "key1"
                                      "\x06\x00\x00\x00"
                                      "value1"
                                      "\xbf\xd1\xd5\x98"
                                      "\x01"
                                      "\x04\x00\x00\x00"
                                      "key2"
                                      "\x06\x00\x00\x00"
                                      "value2"
                                      "\x04\xe6\x3e\x98"
                                      "\x02"
                                      "\x04\x00\x00\x00"
                                      "key1"
                                      "\x9e\x89\xad\x41",
                                      59};

TEST(WALTest, ConstructionWithValidPath) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_test");
  EXPECT_NO_THROW(WAL wal(path));
  EXPECT_TRUE(std::filesystem::exists(path));
}

TEST(WALTest, ConstructionWithInvalidPath) {
  EXPECT_THROW(WAL wal("/non_existent/dir/file.wal"), std::runtime_error);
}

TEST(WALTest, LogPutDoesNotThrow) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_put");
  WAL wal(path);
  EXPECT_NO_THROW(wal.log_put("key1", "value1"));
}

TEST(WALTest, LogRemoveDoesNotThrow) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_remove");
  WAL wal(path);
  EXPECT_NO_THROW(wal.log_remove("key1"));
}

TEST(WALTest, FileGrowsAfterWrites) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_grow");
  WAL wal(path);
  auto size_before = std::filesystem::file_size(path);
  wal.log_put("key1", "value1");
  auto size_after_put = std::filesystem::file_size(path);
  EXPECT_GT(size_after_put, size_before);

  wal.log_remove("key2");
  auto size_after_remove = std::filesystem::file_size(path);
  EXPECT_GT(size_after_remove, size_after_put);
}

TEST(WALTest, ReplayGeneratesCorrectMemtable) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_replay");
  {
    WAL wal(path);
    wal.log_put("key1", "value1");
    wal.log_put("key2", "value2");
    wal.log_remove("key1");
  }

  Memtable memtable;
  {
    WAL wal(path);
    wal.replay(memtable);
  }

  EXPECT_FALSE(memtable.get("key1").has_value());
  auto value2 = memtable.get("key2");
  ASSERT_TRUE(value2.has_value());
  EXPECT_EQ(value2.value(), "value2");
}

TEST(WALTest, ReplayOnEmptyFile) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_empty_replay");
  { WAL wal(path); }

  Memtable memtable;
  {
    WAL wal(path);
    EXPECT_NO_THROW(wal.replay(memtable));
  }

  EXPECT_TRUE(memtable.get("anykey").has_value() == false);
}

TEST(WALTest, WritesMatchGoldenBytes) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_golden_write");
  WAL wal(path);
  wal.log_put("key1", "value1");
  wal.log_put("key2", "value2");
  wal.log_remove("key1");

  EXPECT_EQ(read_file(path), golden_log);
}

TEST(WALTest, ReplayReadsGoldenBytes) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_golden_replay");
  std::ofstream(path, std::ios::binary) << golden_log;

  Memtable memtable;
  WAL wal(path);
  wal.replay(memtable);

  EXPECT_EQ(memtable.size(), 2U);
  EXPECT_FALSE(memtable.get("key1").has_value());
  EXPECT_EQ(memtable.get("key2"), "value2");
  EXPECT_EQ(read_file(path), golden_log);
}

TEST(WALTest, WritesThrowWhenSyncFails) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_sync_failure");
  WAL wal(path);

  // A pipe accepts the write but does not support fsync().
  std::array<int, 2> pipe_fds{};
  ASSERT_EQ(pipe(pipe_fds.data()), 0);
  ASSERT_NE(dup2(pipe_fds[1], find_open_fd(path)), -1);
  EXPECT_THROW(wal.log_put("key", "value"), std::system_error);
  EXPECT_THROW(wal.log_remove("key"), std::system_error);
  close(pipe_fds[0]);
  close(pipe_fds[1]);
}

TEST(WALTest, OversizedWritesLeaveTheLogUnchanged) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_oversized");
  WAL wal(path);
  wal.log_put("key1", "value1");
  const std::string before = read_file(path);

  const std::string big_key(WAL::max_key_size + 1, 'k');
  const std::string big_value(WAL::max_value_size + 1, 'v');
  EXPECT_THROW(wal.log_put(big_key, "value"), std::invalid_argument);
  EXPECT_THROW(wal.log_put("key", big_value), std::invalid_argument);
  EXPECT_THROW(wal.log_remove(big_key), std::invalid_argument);

  EXPECT_EQ(read_file(path), before);
}

TEST(WALTest, WritesAtTheSizeLimitsRoundTrip) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_at_limits");
  const std::string put_key(WAL::max_key_size, 'p');
  const std::string removed_key(WAL::max_key_size, 'r');
  const std::string value(WAL::max_value_size, 'v');
  {
    WAL wal(path);
    wal.log_put(put_key, value);
    wal.log_put(removed_key, "value");
    wal.log_remove(removed_key);
  }

  Memtable memtable;
  WAL wal(path);
  wal.replay(memtable);

  // Compare with EXPECT_TRUE so a failure does not print 64 MiB.
  EXPECT_TRUE(memtable.get(put_key) == value);
  EXPECT_FALSE(memtable.get(removed_key).has_value());
  EXPECT_EQ(memtable.size(), 2U);
}

TEST(WALTest, NullStringViewsRoundTrip) {
  // A default-constructed view has a null data pointer, unlike "". Each one is
  // followed by another record, because a bad checksum hides every record
  // behind it.
  const test::TempDir dir;
  const std::string path = dir.file("wal_null_views");
  {
    WAL wal(path);
    wal.log_put("key1", std::string_view{});
    wal.log_put(std::string_view{}, "value2");
    wal.log_put("key3", "value3");
    wal.log_remove(std::string_view{});
    wal.log_put("key4", "value4");
  }

  Memtable memtable;
  WAL wal(path);
  wal.replay(memtable);

  EXPECT_EQ(memtable.get("key1"), "");
  EXPECT_EQ(memtable.get("key3"), "value3");
  EXPECT_EQ(memtable.get("key4"), "value4");
  // The remove leaves a tombstone, so the empty key counts as an entry.
  EXPECT_FALSE(memtable.get("").has_value());
  EXPECT_EQ(memtable.size(), 4U);
}

TEST(WALTest, ReplayWithCorruptedRecord) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_corrupted_replay");
  {
    WAL wal(path);
    wal.log_put("key1", "value1");
    wal.log_put("key2", "value2");
    wal.log_remove("key1");
  }

  // Corrupt the file by truncating the last 10 bytes.
  {
    auto file_size = std::filesystem::file_size(path);
    ASSERT_EQ(truncate(path.c_str(), file_size - 10), 0);
  }

  Memtable memtable;
  {
    WAL wal(path);
    EXPECT_NO_THROW(wal.replay(memtable));
  }

  // We should have successfully replayed the first two records, but not the
  // corrupted remove record.
  auto value1 = memtable.get("key1");
  ASSERT_TRUE(value1.has_value());
  EXPECT_EQ(value1.value(), "value1");
  auto value2 = memtable.get("key2");
  ASSERT_TRUE(value2.has_value());
  EXPECT_EQ(value2.value(), "value2");
}

TEST(WALTest, ClearTruncatesFile) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_clear");
  WAL wal(path);
  wal.log_put("key1", "value1");
  EXPECT_GT(std::filesystem::file_size(path), 0);
  wal.clear();
  EXPECT_EQ(std::filesystem::file_size(path), 0);
}

TEST(WALTest, WritesAfterClearSurviveReopen) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_write_after_clear");
  {
    WAL wal(path);
    wal.log_put("key1", "value1");
    wal.clear();
    wal.log_put("key2", "value2");
  }

  Memtable memtable;
  WAL wal(path);
  wal.replay(memtable);

  EXPECT_EQ(memtable.size(), 1U);
  EXPECT_EQ(memtable.get("key2"), "value2");
}

TEST(WALTest, ClearThrowsWhenTruncateFails) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_clear_failure");
  WAL wal(path);
  wal.log_put("key1", "value1");
  const std::string before = read_file(path);

  // A read-only descriptor cannot be truncated.
  const int wal_fd = find_open_fd(path);
  const int read_only_fd = open(path.c_str(), O_RDONLY);
  ASSERT_NE(dup2(read_only_fd, wal_fd), -1);
  close(read_only_fd);
  EXPECT_THROW(wal.clear(), std::system_error);

  EXPECT_EQ(read_file(path), before);
}
} // namespace
} // namespace kv
