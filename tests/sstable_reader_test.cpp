#include "memtable.hpp"
#include "sstable_reader.hpp"
#include "sstable_writer.hpp"
#include "test_utils.hpp"
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>
#include <unistd.h>

namespace kv {

namespace {

constexpr std::size_t footer_size = 3 * sizeof(uint64_t);

std::string read_file(const std::string &path) {
  std::ifstream file(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(file), {}};
}

void write_file(const std::string &path, const std::string &bytes) {
  std::ofstream file(path, std::ios::binary | std::ios::trunc);
  file.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

template <typename T>
T read_integer(const std::string &bytes, std::size_t offset) {
  T value;
  std::memcpy(&value, bytes.data() + offset, sizeof(value));
  return value;
}

template <typename T>
void overwrite_integer(std::string &bytes, std::size_t offset, T value) {
  std::memcpy(bytes.data() + offset, &value, sizeof(value));
}

// Return the bytes of a valid SSTable written by SSTableWriter, holding
// "key1" -> "value1" and a tombstone for "key2".
std::string valid_sstable_bytes(const test::TempDir &dir) {
  const std::string path = dir.file("valid");
  {
    SSTableWriter writer(path);
    writer.add_entry("key1", "value1");
    writer.add_entry("key2", std::nullopt);
    writer.finalise();
  }
  return read_file(path);
}

// Return the descriptor number the next open() would use. POSIX always picks
// the lowest free number, so a leaked descriptor changes the result.
int next_free_descriptor() {
  const int fd = open("/dev/null", O_RDONLY);
  close(fd);
  return fd;
}

TEST(SSTableReaderTest, ConstructionWithValidPath) {
  const test::TempDir dir;
  const std::string path = dir.file("sstable_reader_test");
  {
    SSTableWriter writer(path);
    Memtable memtable;
    memtable.put("key1", "value1");
    memtable.put("key2", "value2");
    writer.write_memtable(memtable);
  }

  SSTableReader reader(path);
  EXPECT_TRUE(std::filesystem::exists(path));
  auto value1 = reader.get("key1");
  EXPECT_TRUE(value1.has_value());
  EXPECT_EQ(value1.value(), "value1");
  auto value2 = reader.get("key2");
  EXPECT_TRUE(value2.has_value());
  EXPECT_EQ(value2.value(), "value2");
}

TEST(SSTableReaderTest, ConstructionWithInvalidPath) {
  EXPECT_THROW(SSTableReader reader("/non_existent/dir/file.sstable"),
               std::runtime_error);
}

TEST(SSTableReaderTest, GetReturnsNulloptForMissingKey) {
  const test::TempDir dir;
  const std::string path = dir.file("sstable_reader_test_missing_key");
  {
    SSTableWriter writer(path);
    Memtable memtable;
    memtable.put("key1", "value1");
    memtable.put("key2", "value2");
    memtable.put("key3", "value3");
    writer.write_memtable(memtable);
  }

  SSTableReader reader(path);
  EXPECT_EQ(reader.get("missing_key"), std::nullopt);
}

TEST(SSTableReaderTest, GetReturnsValueForExistingKey) {
  const test::TempDir dir;
  const std::string path = dir.file("sstable_reader_test_existing_key");
  {
    SSTableWriter writer(path);
    Memtable memtable;
    memtable.put("key1", "value1");
    memtable.put("key2", "value2");
    memtable.put("key3", "value3");
    memtable.put("key4", "value4");
    writer.write_memtable(memtable);
  }

  SSTableReader reader(path);
  EXPECT_EQ(reader.get("key1"), "value1");
  EXPECT_EQ(reader.get("key2"), "value2");
  EXPECT_EQ(reader.get("key3"), "value3");
  EXPECT_EQ(reader.get("key4"), "value4");
  EXPECT_EQ(reader.get("key5"), std::nullopt);
}

TEST(SSTableReaderTest, GetReturnsTombstoneForDeletedKey) {
  const test::TempDir dir;
  const std::string path = dir.file("sstable_reader_test_deleted_key");
  {
    SSTableWriter writer(path);
    Memtable memtable;
    memtable.put("key1", "value1");
    memtable.put("key2", "value2");
    memtable.put("key3", "value3");
    memtable.remove("key1");
    writer.write_memtable(memtable);
  }

  SSTableReader reader(path);
  auto result = reader.get("key1");
  ASSERT_TRUE(result.has_value());
  EXPECT_FALSE(result.value().has_value());
}

TEST(SSTableReaderTest, FailedConstructionClosesFileDescriptor) {
  const test::TempDir dir;
  const std::string path = dir.file("corrupt");
  std::string bytes = valid_sstable_bytes(dir);
  const std::size_t footer_start = bytes.size() - footer_size;
  const auto bloom_filter_offset =
      read_integer<uint64_t>(bytes, footer_start + sizeof(uint64_t));
  // Clear the filter's bit count, which fails after the file has been opened.
  overwrite_integer<uint64_t>(bytes, bloom_filter_offset, 0);
  write_file(path, bytes);

  const int expected = next_free_descriptor();
  ASSERT_NE(expected, -1);
  EXPECT_THROW(SSTableReader reader(path), std::runtime_error);
  EXPECT_EQ(next_free_descriptor(), expected);
}

} // namespace
} // namespace kv
