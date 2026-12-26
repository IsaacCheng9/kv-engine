#include "memtable.hpp"
#include "test_utils.hpp"
#include "wal.hpp"
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <iterator>
#include <signal.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/resource.h>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <zlib.h>

namespace kv {

namespace {

[[nodiscard]] std::string read_file(const std::string &path) {
  std::ifstream file(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(file), {}};
}

// Return the descriptor a WAL has open on `path`. Tests swap or close it to
// make real system calls fail, without a fault-injection hook in the WAL.
[[nodiscard]] int find_open_fd(const std::string &path) {
  struct stat target = {};
  if (stat(path.c_str(), &target) == 0) {
    for (int fd = 0; fd < 1024; ++fd) {
      struct stat candidate = {};
      if (fstat(fd, &candidate) == 0 && candidate.st_dev == target.st_dev &&
          candidate.st_ino == target.st_ino) {
        return fd;
      }
    }
  }
  throw std::runtime_error("No open descriptor for " + path);
}

// Point the WAL's descriptor on `path` at a fresh one opened with `flags`.
void reopen_wal_fd(const std::string &path, int flags) {
  const int wal_fd = find_open_fd(path);
  const int new_fd = open(path.c_str(), flags);
  ASSERT_NE(new_fd, -1);
  ASSERT_NE(dup2(new_fd, wal_fd), -1);
  close(new_fd);
}

// Stop this process from growing any file past `size` bytes, as if the disk
// were full, until the end of the scope. A write that crosses the limit is cut
// short, and one that starts at it fails with `EFBIG`.
class ScopedFileSizeLimit {
public:
  explicit ScopedFileSizeLimit(std::uintmax_t size) {
    // A write at the limit also raises SIGXFSZ, which kills the process by
    // default.
    struct sigaction ignore = {};
    ignore.sa_handler = SIG_IGN;
    EXPECT_EQ(sigaction(SIGXFSZ, &ignore, &old_action_), 0);

    EXPECT_EQ(getrlimit(RLIMIT_FSIZE, &old_limit_), 0);
    struct rlimit limit = old_limit_;
    limit.rlim_cur = static_cast<rlim_t>(size);
    EXPECT_EQ(setrlimit(RLIMIT_FSIZE, &limit), 0);
  }

  ~ScopedFileSizeLimit() {
    EXPECT_EQ(setrlimit(RLIMIT_FSIZE, &old_limit_), 0);
    EXPECT_EQ(sigaction(SIGXFSZ, &old_action_, nullptr), 0);
  }

  ScopedFileSizeLimit(const ScopedFileSizeLimit &) = delete;
  ScopedFileSizeLimit &operator=(const ScopedFileSizeLimit &) = delete;
  ScopedFileSizeLimit(ScopedFileSizeLimit &&) = delete;
  ScopedFileSizeLimit &operator=(ScopedFileSizeLimit &&) = delete;

private:
  struct rlimit old_limit_ = {};
  struct sigaction old_action_ = {};
};

void append_to_file(const std::string &path, std::string_view bytes) {
  std::ofstream file(path, std::ios::binary | std::ios::app);
  file << bytes;
  ASSERT_TRUE(file.flush());
}

[[nodiscard]] std::string encode_integer(uint32_t value) {
  return {reinterpret_cast<const char *>(&value), sizeof(value)};
}

// Complete a hand-built record with a valid checksum, so that a test can show
// it is rejected for some other reason.
[[nodiscard]] std::string with_checksum(std::string record) {
  const auto checksum = crc32(0, reinterpret_cast<const Bytef *>(record.data()),
                              static_cast<uInt>(record.size()));
  return record + encode_integer(static_cast<uint32_t>(checksum));
}

[[nodiscard]] std::string encode_put(std::string_view key,
                                     std::string_view value) {
  std::string record = "\x01";
  record += encode_integer(static_cast<uint32_t>(key.size()));
  record += key;
  record += encode_integer(static_cast<uint32_t>(value.size()));
  record += value;
  return with_checksum(std::move(record));
}

[[nodiscard]] std::string encode_remove(std::string_view key) {
  std::string record = "\x02";
  record += encode_integer(static_cast<uint32_t>(key.size()));
  record += key;
  return with_checksum(std::move(record));
}

// Replay a log holding one good record followed by `corrupt_tail`. Check that
// replay cuts the file back to the good record, and that a record appended
// after the repair survives another reopen.
void expect_tail_repaired(std::string_view corrupt_tail) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_corrupt_tail");
  std::uintmax_t good_size = 0;
  {
    WAL wal(path);
    wal.log_put("good", "value");
    good_size = std::filesystem::file_size(path);
  }
  append_to_file(path, corrupt_tail);

  {
    Memtable memtable;
    WAL wal(path);
    ASSERT_NO_THROW(wal.replay(memtable));
    EXPECT_EQ(std::filesystem::file_size(path), good_size);
    EXPECT_EQ(memtable.size(), 1U);
    EXPECT_EQ(memtable.get("good"), "value");
    wal.log_put("later", "value");
  }

  Memtable memtable;
  WAL wal(path);
  wal.replay(memtable);
  EXPECT_EQ(memtable.size(), 2U);
  EXPECT_EQ(memtable.get("good"), "value");
  EXPECT_EQ(memtable.get("later"), "value");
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
  // Use a new log for each write, because the first failure stops the log from
  // accepting any more.
  const auto expect_sync_error = [](const auto &write) {
    const test::TempDir dir;
    const std::string path = dir.file("wal_sync_failure");
    WAL wal(path);

    // A pipe accepts the write but does not support fsync().
    std::array<int, 2> pipe_fds{};
    ASSERT_EQ(pipe(pipe_fds.data()), 0);
    ASSERT_NE(dup2(pipe_fds[1], find_open_fd(path)), -1);
    try {
      write(wal);
      ADD_FAILURE() << "The write did not throw.";
    } catch (const std::system_error &error) {
      // Truncating a pipe fails too, but must not hide the first error.
      EXPECT_TRUE(std::string_view(error.what()).contains("fsync"))
          << error.what();
    }
    close(pipe_fds[0]);
    close(pipe_fds[1]);
  };

  expect_sync_error([](WAL &wal) { wal.log_put("key", "value"); });
  expect_sync_error([](WAL &wal) { wal.log_remove("key"); });
}

TEST(WALTest, WritesAfterFailedWriteSurviveReopen) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_short_write");
  {
    WAL wal(path);
    wal.log_put("before", "value");
    const std::string before = read_file(path);

    // Leave room for only part of the next record.
    {
      const ScopedFileSizeLimit limit(before.size() + 10);
      EXPECT_THROW(wal.log_put("failed", "value"), std::system_error);
    }
    EXPECT_EQ(read_file(path), before);
    {
      const ScopedFileSizeLimit limit(before.size() + 10);
      EXPECT_THROW(wal.log_remove("before"), std::system_error);
    }
    EXPECT_EQ(read_file(path), before);

    wal.log_put("after1", "value1");
    wal.log_put("after2", "value2");
  }

  Memtable memtable;
  WAL wal(path);
  wal.replay(memtable);

  EXPECT_EQ(memtable.size(), 3U);
  EXPECT_EQ(memtable.get("before"), "value");
  EXPECT_EQ(memtable.get("after1"), "value1");
  EXPECT_EQ(memtable.get("after2"), "value2");
}

TEST(WALTest, WritesThrowAfterFailedRollback) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_rollback_failure");
  {
    WAL wal(path);
    wal.log_put("before", "value");
    const std::string before = read_file(path);

    // A pipe supports neither fsync() nor ftruncate(), so both the write and
    // its rollback fail.
    const int wal_fd = find_open_fd(path);
    const int log_fd = dup(wal_fd);
    ASSERT_NE(log_fd, -1);
    std::array<int, 2> pipe_fds{};
    ASSERT_EQ(pipe(pipe_fds.data()), 0);
    ASSERT_NE(dup2(pipe_fds[1], wal_fd), -1);
    EXPECT_THROW(wal.log_put("failed", "value"), std::system_error);

    // Restore the working descriptor, so that only the WAL's own record of the
    // failure can make these writes throw.
    ASSERT_NE(dup2(log_fd, wal_fd), -1);
    close(log_fd);
    close(pipe_fds[0]);
    close(pipe_fds[1]);
    EXPECT_THROW(wal.log_put("key", "value"), std::runtime_error);
    EXPECT_THROW(wal.log_remove("before"), std::runtime_error);
    EXPECT_EQ(read_file(path), before);
  }

  // Reopening the log makes it usable again.
  Memtable memtable;
  WAL wal(path);
  wal.replay(memtable);
  EXPECT_EQ(memtable.size(), 1U);
  EXPECT_EQ(memtable.get("before"), "value");
  EXPECT_NO_THROW(wal.log_put("after", "value"));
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

TEST(WALTest, ReplayRepairsPartialPut) {
  // Cut the record at every length, which covers the operation type, both
  // length prefixes, the key, the value, and the checksum.
  const std::string record = encode_put("key", "value");
  for (std::size_t size = 1; size < record.size(); ++size) {
    SCOPED_TRACE(size);
    expect_tail_repaired(std::string_view(record).substr(0, size));
  }
}

TEST(WALTest, ReplayRepairsPartialRemove) {
  const std::string record = encode_remove("key");
  for (std::size_t size = 1; size < record.size(); ++size) {
    SCOPED_TRACE(size);
    expect_tail_repaired(std::string_view(record).substr(0, size));
  }
}

TEST(WALTest, ReplayRepairsUnknownOperationType) {
  for (const char op_type : {'\x00', '\x03', '\xff'}) {
    SCOPED_TRACE(static_cast<int>(op_type));
    std::string record(1, op_type);
    record += encode_integer(3);
    record += "key";
    expect_tail_repaired(with_checksum(std::move(record)));
  }
}

TEST(WALTest, ReplayRepairsZeroFilledTail) {
  // A crash can extend the file without writing the data, leaving zeros.
  expect_tail_repaired(std::string(4096, '\0'));
}

TEST(WALTest, ReplayRepairsChecksumMismatch) {
  // Flip one bit in the last byte of the key, the value, and the checksum.
  const std::string put = encode_put("key", "value");
  const std::string remove = encode_remove("key");
  for (const std::size_t position :
       {std::size_t{7}, std::size_t{16}, put.size() - 1}) {
    SCOPED_TRACE(position);
    std::string record = put;
    record[position] ^= 0x01;
    expect_tail_repaired(record);
  }
  for (const std::size_t position : {std::size_t{7}, remove.size() - 1}) {
    SCOPED_TRACE(position);
    std::string record = remove;
    record[position] ^= 0x01;
    expect_tail_repaired(record);
  }
}

TEST(WALTest, ReplayDiscardsIntactRecordsBehindCorruption) {
  std::string tail = encode_put("bad", "value");
  tail.back() ^= 0x01;
  tail += encode_put("behind", "value");
  expect_tail_repaired(tail);
}

TEST(WALTest, ReplayRepairsHugeKeyLength) {
  for (const std::string op_type : {"\x01", "\x02"}) {
    for (const uint32_t length :
         {UINT32_MAX, static_cast<uint32_t>(WAL::max_key_size + 1),
          static_cast<uint32_t>(WAL::max_key_size)}) {
      SCOPED_TRACE(length);
      expect_tail_repaired(op_type + encode_integer(length) + "key");
    }
  }
}

TEST(WALTest, ReplayRepairsHugeValueLength) {
  for (const uint32_t length :
       {UINT32_MAX, static_cast<uint32_t>(WAL::max_value_size + 1),
        static_cast<uint32_t>(WAL::max_value_size)}) {
    SCOPED_TRACE(length);
    expect_tail_repaired("\x01" + encode_integer(3) + "key" +
                         encode_integer(length) + "value");
  }
}

TEST(WALTest, ReplayRejectsCompleteRecordsOverTheLimits) {
  // Every byte is present and the checksums match, so only the limits can
  // reject these records.
  const std::string big_key(WAL::max_key_size + 1, 'k');
  const std::string big_value(WAL::max_value_size + 1, 'v');
  expect_tail_repaired(encode_put(big_key, "value"));
  expect_tail_repaired(encode_put("key", big_value));
  expect_tail_repaired(encode_remove(big_key));
}

TEST(WALTest, ReplayRepairsLogWithNoGoodRecords) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_all_corrupt");
  append_to_file(path, "corrupt");

  Memtable memtable;
  WAL wal(path);
  wal.replay(memtable);

  EXPECT_EQ(memtable.size(), 0U);
  EXPECT_EQ(std::filesystem::file_size(path), 0U);
}

TEST(WALTest, ReplayRepairsTailWhenStderrIsUnwritable) {
  // Writing to a read-only descriptor fails, as it can for a log file on a
  // full disk.
  const int saved_stderr = dup(STDERR_FILENO);
  ASSERT_NE(saved_stderr, -1);
  const int read_only_fd = open("/dev/null", O_RDONLY);
  ASSERT_NE(read_only_fd, -1);
  ASSERT_NE(dup2(read_only_fd, STDERR_FILENO), -1);
  close(read_only_fd);

  expect_tail_repaired("corrupt");

  EXPECT_NE(dup2(saved_stderr, STDERR_FILENO), -1);
  close(saved_stderr);
  std::clearerr(stderr);
}

TEST(WALTest, ReplayDoesNotTruncateCleanLog) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_clean");
  WAL wal(path);
  wal.log_put("key1", "value1");
  const std::string before = read_file(path);

  // Truncating a read-only descriptor fails, so replay would throw if it
  // tried to.
  reopen_wal_fd(path, O_RDONLY);
  Memtable memtable;
  EXPECT_NO_THROW(wal.replay(memtable));

  EXPECT_EQ(memtable.get("key1"), "value1");
  EXPECT_EQ(read_file(path), before);
}

TEST(WALTest, ReplayThrowsWhenRepairFails) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_repair_failure");
  WAL wal(path);
  wal.log_put("key1", "value1");
  append_to_file(path, "corrupt");
  const std::string before = read_file(path);

  reopen_wal_fd(path, O_RDONLY);
  Memtable memtable;
  EXPECT_THROW(wal.replay(memtable), std::system_error);

  EXPECT_EQ(read_file(path), before);
}

TEST(WALTest, ReplayDoesNotTreatReadErrorAsCorruption) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_read_failure");
  WAL wal(path);
  wal.log_put("key1", "value1");
  const std::string before = read_file(path);

  // A write-only descriptor could be truncated, but not read.
  reopen_wal_fd(path, O_WRONLY | O_APPEND);
  Memtable memtable;
  EXPECT_THROW(wal.replay(memtable), std::system_error);

  EXPECT_EQ(read_file(path), before);
}

TEST(WALTest, ReplayThrowsWhenFileSizeIsUnavailable) {
  const test::TempDir dir;
  const std::string path = dir.file("wal_stat_failure");
  WAL wal(path);
  wal.log_put("key1", "value1");
  const std::string before = read_file(path);

  ASSERT_EQ(close(find_open_fd(path)), 0);
  Memtable memtable;
  EXPECT_THROW(wal.replay(memtable), std::system_error);

  EXPECT_EQ(read_file(path), before);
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
  reopen_wal_fd(path, O_RDONLY);
  EXPECT_THROW(wal.clear(), std::system_error);

  EXPECT_EQ(read_file(path), before);
}
} // namespace
} // namespace kv
