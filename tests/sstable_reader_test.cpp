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
#include <sys/stat.h>
#include <unistd.h>

namespace kv {

namespace {

constexpr std::size_t footer_size = 3 * sizeof(uint64_t);
constexpr const char *out_of_bounds = "runs past the end of its block";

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

// Hold the offsets of the blocks in an SSTable, as recorded in its footer.
struct Layout {
  explicit Layout(const std::string &bytes)
      : footer(bytes.size() - footer_size),
        index(read_integer<uint64_t>(bytes, footer)),
        bloom_filter(read_integer<uint64_t>(bytes, footer + sizeof(uint64_t))) {
  }

  std::size_t footer;
  std::size_t index;
  std::size_t bloom_filter;
};

// Run `action` and return the message of the std::runtime_error it throws, or
// an empty string if it throws nothing. Tests match on the message because a
// late check, or hitting the end of the file, would throw the same type.
template <typename Action> std::string runtime_error_message(Action action) {
  try {
    action();
  } catch (const std::runtime_error &error) { return error.what(); }
  return "";
}

// Write `bytes` to a file and return the error from opening it as an SSTable.
std::string load_error(const test::TempDir &dir, const std::string &bytes) {
  const std::string path = dir.file("corrupt");
  write_file(path, bytes);
  return runtime_error_message([&] { SSTableReader reader(path); });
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
  // Clear the filter's bit count, which fails after the file has been opened.
  overwrite_integer<uint64_t>(bytes, Layout(bytes).bloom_filter, 0);
  write_file(path, bytes);

  const int expected = next_free_descriptor();
  ASSERT_NE(expected, -1);
  EXPECT_THROW(SSTableReader reader(path), std::runtime_error);
  EXPECT_EQ(next_free_descriptor(), expected);
}

TEST(SSTableReaderTest, LoadErrorNamesTheFile) {
  const test::TempDir dir;
  EXPECT_PRED_FORMAT2(testing::IsSubstring, dir.file("corrupt"),
                      load_error(dir, ""));
}

TEST(SSTableReaderTest, RejectsFileSmallerThanFooter) {
  const test::TempDir dir;
  for (std::size_t size = 0; size < footer_size; ++size) {
    SCOPED_TRACE(size);
    EXPECT_PRED_FORMAT2(testing::IsSubstring, "too small to contain a footer",
                        load_error(dir, std::string(size, '\0')));
  }
}

TEST(SSTableReaderTest, RejectsUnseekableFile) {
  const test::TempDir dir;
  const std::string path = dir.file("fifo");
  ASSERT_EQ(mkfifo(path.c_str(), 0600), 0);
  // Hold the write end open so that the reader's open() doesn't block.
  const int fd = open(path.c_str(), O_RDWR);
  ASSERT_NE(fd, -1);
  EXPECT_PRED_FORMAT2(
      testing::IsSubstring, "lseek failed",
      runtime_error_message([&] { SSTableReader reader(path); }));
  close(fd);
}

TEST(SSTableReaderTest, RejectsTruncationThatDecodesAsHugeBloomFilter) {
  const test::TempDir dir;
  const std::string path = dir.file("full");
  {
    SSTableWriter writer(path);
    const std::string value(100, 'v');
    writer.add_entry("key0000000000000", value);
    writer.add_entry("key0000000000001", value);
    writer.finalise();
  }

  // Cut the file just after the second entry's value length. The last eight
  // bytes are then "0001" and 100, which decode as a size of around 400 GiB.
  const std::string bytes = read_file(path).substr(0, 148);
  ASSERT_EQ(read_integer<uint64_t>(bytes, 140), 0x6431303030U);
  EXPECT_PRED_FORMAT2(testing::IsSubstring,
                      "invalid Bloom filter offset or size",
                      load_error(dir, bytes));
}

TEST(SSTableReaderTest, RejectsTruncationAtEveryLength) {
  const test::TempDir dir;
  const std::string bytes = valid_sstable_bytes(dir);
  EXPECT_EQ(load_error(dir, bytes), "");
  for (std::size_t size = 0; size < bytes.size(); ++size) {
    SCOPED_TRACE(size);
    EXPECT_NE(load_error(dir, bytes.substr(0, size)), "");
  }
}

TEST(SSTableReaderTest, RejectsInvalidBloomFilterLocation) {
  const test::TempDir dir;
  const std::string valid = valid_sstable_bytes(dir);
  const Layout layout(valid);
  const uint64_t valid_size = layout.footer - layout.bloom_filter;

  struct Case {
    uint64_t offset;
    uint64_t size;
  };
  const Case cases[] = {
      {layout.bloom_filter, valid_size - 1},
      {layout.bloom_filter, valid_size + 1},
      {layout.bloom_filter, uint64_t{1} << 40},
      {layout.bloom_filter, UINT64_MAX},
      {layout.footer + 1, 0},
      {UINT64_MAX, valid_size},
      // The offset and size add up to the footer's offset, but only by
      // wrapping around.
      {UINT64_MAX - 7, layout.footer + 8},
      {layout.footer + 1, UINT64_MAX},
  };
  for (const auto &[offset, size] : cases) {
    SCOPED_TRACE(testing::Message() << "offset " << offset << " size " << size);
    std::string bytes = valid;
    overwrite_integer(bytes, layout.footer + sizeof(uint64_t), offset);
    overwrite_integer(bytes, layout.footer + 2 * sizeof(uint64_t), size);
    EXPECT_PRED_FORMAT2(testing::IsSubstring,
                        "invalid Bloom filter offset or size",
                        load_error(dir, bytes));
  }
}

TEST(SSTableReaderTest, RejectsInvalidBloomFilterContents) {
  const test::TempDir dir;
  std::string bytes = valid_sstable_bytes(dir);
  overwrite_integer(bytes, Layout(bytes).bloom_filter, UINT64_MAX);
  EXPECT_PRED_FORMAT2(testing::IsSubstring, "Bloom filter bit array",
                      load_error(dir, bytes));
}

TEST(SSTableReaderTest, RejectsIndexOffsetPastBloomFilter) {
  const test::TempDir dir;
  const std::string valid = valid_sstable_bytes(dir);
  const Layout layout(valid);
  for (const uint64_t offset :
       {uint64_t{layout.bloom_filter + 1}, uint64_t{UINT64_MAX}}) {
    SCOPED_TRACE(offset);
    std::string bytes = valid;
    overwrite_integer(bytes, layout.footer, offset);
    EXPECT_PRED_FORMAT2(testing::IsSubstring, "invalid index offset",
                        load_error(dir, bytes));
  }
}

TEST(SSTableReaderTest, RejectsEmptyIndex) {
  const test::TempDir dir;
  const std::string path = dir.file("empty");
  {
    SSTableWriter writer(path);
    writer.finalise();
  }
  EXPECT_PRED_FORMAT2(testing::IsSubstring, "index is empty",
                      load_error(dir, read_file(path)));

  // An index offset that skips every index entry has the same effect.
  std::string bytes = valid_sstable_bytes(dir);
  const Layout layout(bytes);
  overwrite_integer<uint64_t>(bytes, layout.footer, layout.bloom_filter);
  EXPECT_PRED_FORMAT2(testing::IsSubstring, "index is empty",
                      load_error(dir, bytes));
}

TEST(SSTableReaderTest, RejectsIndexKeyLengthPastIndexBlock) {
  const test::TempDir dir;
  const std::string valid = valid_sstable_bytes(dir);
  const Layout layout(valid);
  // Each index entry is a 4-byte length, a 4-byte key, and an 8-byte offset.
  const std::size_t last_entry = layout.index + 16;
  ASSERT_EQ(last_entry + 16, layout.bloom_filter);
  // The first length leaves no room for the data offset after the key, the
  // second puts the key itself past the block, and the third is the maximum.
  for (const uint32_t key_length : {5U, 13U, UINT32_MAX}) {
    SCOPED_TRACE(key_length);
    std::string bytes = valid;
    overwrite_integer(bytes, last_entry, key_length);
    EXPECT_PRED_FORMAT2(testing::IsSubstring, out_of_bounds,
                        load_error(dir, bytes));
  }
}

TEST(SSTableReaderTest, RejectsIndexThatStopsShortOfBloomFilter) {
  const test::TempDir dir;
  std::string bytes = valid_sstable_bytes(dir);
  const Layout layout(bytes);
  // Shrinking the last key by two bytes leaves two bytes unaccounted for, which
  // is too few for another entry's key length.
  overwrite_integer<uint32_t>(bytes, layout.index + 16, 2);
  // Keep the shifted data offset in range, so that only the gap is invalid.
  overwrite_integer<uint64_t>(bytes, layout.index + 22, 0);
  EXPECT_PRED_FORMAT2(testing::IsSubstring, out_of_bounds,
                      load_error(dir, bytes));
}

TEST(SSTableReaderTest, RejectsDataOffsetOutsideDataBlock) {
  const test::TempDir dir;
  const std::string valid = valid_sstable_bytes(dir);
  const Layout layout(valid);
  for (const uint64_t offset : {uint64_t{layout.index}, uint64_t{UINT64_MAX}}) {
    SCOPED_TRACE(offset);
    std::string bytes = valid;
    overwrite_integer(bytes, layout.index + 8, offset);
    EXPECT_PRED_FORMAT2(testing::IsSubstring, "points outside the data block",
                        load_error(dir, bytes));
  }
}

// Each case overwrites one length field of the only entry in an SSTable, which
// is a 4-byte length, "key1", a 4-byte length, and "value1".
struct CorruptEntryCase {
  std::size_t field_offset;
  uint32_t length;
};
constexpr std::size_t value_length_offset = 8;
constexpr CorruptEntryCase corrupt_entry_cases[] = {
    // The key ends too close to the end of the block for a value length.
    {0, 11},
    // The key ends one byte past the end of the block, or far past it.
    {0, 15},
    {0, UINT32_MAX},
    // The value ends one byte past the end of the block, or far past it with
    // the largest length that isn't the tombstone marker.
    {value_length_offset, 7},
    {value_length_offset, UINT32_MAX - 1},
};

// Write an SSTable holding "key1" -> `value` with one length overwritten.
void write_corrupt_entry(const std::string &path,
                         const CorruptEntryCase &corrupt_case,
                         const std::string &value = "value1") {
  {
    SSTableWriter writer(path);
    writer.add_entry("key1", value);
    writer.finalise();
  }
  std::string bytes = read_file(path);
  overwrite_integer(bytes, corrupt_case.field_offset, corrupt_case.length);
  write_file(path, bytes);
}

TEST(SSTableReaderTest, GetRejectsLengthsPastDataBlock) {
  for (const auto &corrupt_case : corrupt_entry_cases) {
    SCOPED_TRACE(testing::Message() << "field " << corrupt_case.field_offset
                                    << " length " << corrupt_case.length);
    const test::TempDir dir;
    const std::string path = dir.file("corrupt");
    write_corrupt_entry(path, corrupt_case);
    SSTableReader reader(path);
    EXPECT_PRED_FORMAT2(
        testing::IsSubstring, out_of_bounds,
        runtime_error_message([&] { (void)reader.get("key1"); }));
  }
}

TEST(SSTableReaderTest, GetRejectsKeyLengthFieldPastDataBlock) {
  const test::TempDir dir;
  const std::string path = dir.file("corrupt");
  std::string bytes = valid_sstable_bytes(dir);
  const Layout layout(bytes);
  // Point the first index entry at the last byte of the data block, which is a
  // valid offset but leaves no room for a key length.
  overwrite_integer<uint64_t>(bytes, layout.index + 8, layout.index - 1);
  write_file(path, bytes);
  SSTableReader reader(path);
  EXPECT_PRED_FORMAT2(testing::IsSubstring, out_of_bounds,
                      runtime_error_message([&] { (void)reader.get("key1"); }));
}

TEST(SSTableReaderTest, NextEntryRejectsLengthsPastDataBlock) {
  for (const auto &corrupt_case : corrupt_entry_cases) {
    SCOPED_TRACE(testing::Message() << "field " << corrupt_case.field_offset
                                    << " length " << corrupt_case.length);
    const test::TempDir dir;
    const std::string path = dir.file("corrupt");
    write_corrupt_entry(path, corrupt_case);
    SSTableReader reader(path);
    std::string key;
    std::optional<std::string> value;
    EXPECT_PRED_FORMAT2(
        testing::IsSubstring, out_of_bounds,
        runtime_error_message([&] { (void)reader.next_entry(key, value); }));
  }
}

TEST(SSTableReaderTest, NextEntryDoesNotAdvancePastCorruptEntry) {
  const test::TempDir dir;
  const std::string path = dir.file("corrupt");
  // Eight zero bytes also parse as an entry with an empty key and value, so a
  // reader that resumed inside the corrupt entry would return that instead.
  write_corrupt_entry(path, {value_length_offset, 9}, std::string(8, '\0'));
  SSTableReader reader(path);
  std::string key;
  std::optional<std::string> value;
  const auto read_next = [&] { (void)reader.next_entry(key, value); };
  EXPECT_PRED_FORMAT2(testing::IsSubstring, out_of_bounds,
                      runtime_error_message(read_next));
  EXPECT_PRED_FORMAT2(testing::IsSubstring, out_of_bounds,
                      runtime_error_message(read_next));
}

TEST(SSTableReaderTest, NextEntryRejectsKeyLengthFieldPastDataBlock) {
  const test::TempDir dir;
  const std::string path = dir.file("corrupt");
  // Shorten the value by one byte, which leaves a single byte in the data block
  // where the next entry's key length should be.
  write_corrupt_entry(path, {value_length_offset, 5});
  SSTableReader reader(path);
  std::string key;
  std::optional<std::string> value;
  ASSERT_TRUE(reader.next_entry(key, value));
  EXPECT_EQ(value, "value");
  EXPECT_PRED_FORMAT2(
      testing::IsSubstring, out_of_bounds,
      runtime_error_message([&] { (void)reader.next_entry(key, value); }));
}

TEST(SSTableReaderTest, NextEntryReturnsEntriesInOrder) {
  const test::TempDir dir;
  const std::string path = dir.file("entries");
  {
    SSTableWriter writer(path);
    writer.add_entry("", "empty key");
    writer.add_entry("key1", "");
    writer.add_entry("key2", std::nullopt);
    writer.finalise();
  }

  SSTableReader reader(path);
  std::string key;
  std::optional<std::string> value;
  ASSERT_TRUE(reader.next_entry(key, value));
  EXPECT_EQ(key, "");
  EXPECT_EQ(value, "empty key");
  ASSERT_TRUE(reader.next_entry(key, value));
  EXPECT_EQ(key, "key1");
  EXPECT_EQ(value, "");
  ASSERT_TRUE(reader.next_entry(key, value));
  EXPECT_EQ(key, "key2");
  EXPECT_EQ(value, std::nullopt);
  EXPECT_FALSE(reader.next_entry(key, value));
}

} // namespace
} // namespace kv
