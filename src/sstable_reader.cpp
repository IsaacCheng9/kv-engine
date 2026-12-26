#include "sstable_reader.hpp"
#include "io_utils.hpp"
#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <sys/fcntl.h>
#include <sys/types.h>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>

namespace kv {

namespace {

int open_for_reading(const std::string &path) {
  const int fd = open(path.c_str(), O_RDONLY, 0644);
  // May fail due to invalid path, no permissions, etc.
  if (fd == -1) {
    throw std::runtime_error("Failed to open file: " + path);
  }
  return fd;
}

// Throw unless `length` bytes starting at `cursor` end at or before `end`. The
// lengths come from the file, so compare against the space left instead of
// computing cursor + length, which could overflow.
void check_bounds(uint64_t cursor, uint64_t length, uint64_t end) {
  if (cursor > end || length > end - cursor) {
    throw std::runtime_error("SSTable field runs past the end of its block");
  }
}

// Read an integer that must end at or before `end`, then advance `cursor` past
// it.
template <typename T> T read_integer(int fd, uint64_t &cursor, uint64_t end) {
  check_bounds(cursor, sizeof(T), end);
  T value;
  pread_exact(fd, &value, sizeof(value), static_cast<off_t>(cursor));
  cursor += sizeof(value);
  return value;
}

// Read `length` bytes that must end at or before `end` into `out`, then advance
// `cursor` past them. Checking first stops a corrupt length from causing a huge
// allocation.
void read_string(int fd, std::string &out, uint32_t length, uint64_t &cursor,
                 uint64_t end) {
  check_bounds(cursor, length, end);
  out.resize(length);
  pread_exact(fd, out.data(), length, static_cast<off_t>(cursor));
  cursor += length;
}

} // namespace

SSTableReader::SSTableReader(const std::string &path)
    : SSTableReader(open_for_reading(path)) {
  try {
    load();
  } catch (const std::runtime_error &error) {
    // Name the file, as the engine opens every SSTable in its data directory.
    throw std::runtime_error("Failed to load SSTable " + path + ": " +
                             error.what());
  }
}

void SSTableReader::load() {
  // Footer is 24 bytes: 8 bytes for index offset, 8 bytes for Bloom filter
  // offset, and 8 bytes for Bloom filter size.
  const off_t end_position = lseek(fd_, 0, SEEK_END);
  if (end_position == -1) {
    throw std::system_error(errno, std::generic_category(), "lseek failed");
  }
  const auto file_size = static_cast<uint64_t>(end_position);
  constexpr uint64_t footer_size = 3 * sizeof(uint64_t);
  if (file_size < footer_size) {
    throw std::runtime_error("SSTable is too small to contain a footer");
  }
  const uint64_t footer_start = file_size - footer_size;
  uint64_t cursor = footer_start;
  const auto index_offset = read_integer<uint64_t>(fd_, cursor, file_size);
  const auto bloom_filter_offset =
      read_integer<uint64_t>(fd_, cursor, file_size);
  const auto bloom_filter_size = read_integer<uint64_t>(fd_, cursor, file_size);

  // An incomplete file has arbitrary bytes where the footer should be, so check
  // them before using them as an allocation size or a file offset. The blocks
  // are contiguous (data, index, Bloom filter, footer), so the Bloom filter
  // must fill the gap between its offset and the footer exactly. Subtracting
  // only once the offset is known to be in range avoids unsigned wrap-around.
  if (bloom_filter_offset > footer_start ||
      bloom_filter_size != footer_start - bloom_filter_offset) {
    throw std::runtime_error("SSTable footer has an invalid Bloom filter "
                             "offset or size");
  }
  if (index_offset > bloom_filter_offset) {
    throw std::runtime_error("SSTable footer has an invalid index offset");
  }
  if (index_offset == bloom_filter_offset) {
    throw std::runtime_error("SSTable index is empty");
  }

  // Load and deserialise the Bloom filter.
  std::vector<uint8_t> bloom_filter_data(bloom_filter_size);
  pread_exact(fd_, bloom_filter_data.data(), bloom_filter_size,
              static_cast<off_t>(bloom_filter_offset));
  bloom_filter_ = BloomFilter::deserialise(bloom_filter_data);

  // Save the offset where the index block starts.
  data_end_ = index_offset;

  // No read may pass bloom_filter_offset, so the loop can only finish with the
  // cursor exactly on it. An index that doesn't fill its block throws instead.
  cursor = index_offset;
  while (cursor < bloom_filter_offset) {
    const auto key_length =
        read_integer<uint32_t>(fd_, cursor, bloom_filter_offset);
    std::string key;
    read_string(fd_, key, key_length, cursor, bloom_filter_offset);
    const auto data_offset =
        read_integer<uint64_t>(fd_, cursor, bloom_filter_offset);
    if (data_offset >= data_end_) {
      throw std::runtime_error("SSTable index points outside the data block");
    }

    index_.emplace_back(std::move(key), data_offset);
  }
}

SSTableReader::~SSTableReader() { close(fd_); }

std::optional<std::optional<std::string>>
SSTableReader::get(std::string_view key) {
  // Check the Bloom filter first. If it returns false, we know for sure the key
  // doesn't exist and can skip the index lookup and disk read. If it returns
  // true, the key might exist, so we proceed with the index lookup and disk
  // read to confirm.
  if (!bloom_filter_->might_contain(key)) {
    return std::nullopt;
  }

  // Find the key from the index using binary search.
  auto iterator = std::lower_bound(
      index_.begin(), index_.end(), key,
      [](const auto &entry, const auto &key) { return entry.first < key; });
  if (iterator == index_.end() || iterator->first != key) {
    return std::nullopt;
  }

  std::size_t cursor = iterator->second;

  // Skip the key (4-byte length field + key bytes).
  uint32_t key_length;
  pread_exact(fd_, &key_length, sizeof(key_length), cursor);
  cursor += sizeof(key_length) + key_length;

  uint32_t value_length;
  pread_exact(fd_, &value_length, sizeof(value_length), cursor);
  cursor += sizeof(value_length);
  // Key was deleted, so a tombstone marker is written instead of the value.
  if (value_length == UINT32_MAX) {
    return std::optional<std::string>{std::nullopt};
  }
  std::string value(value_length, '\0');
  pread_exact(fd_, value.data(), value_length, cursor);

  return std::optional<std::string>{value};
}

void SSTableReader::seek_to_first() { read_position_ = 0; }

bool SSTableReader::next_entry(std::string &out_key,
                               std::optional<std::string> &out_value) {
  if (read_position_ >= data_end_) {
    return false;
  }

  uint32_t key_length;
  pread_exact(fd_, &key_length, sizeof(key_length), read_position_);
  read_position_ += sizeof(key_length);

  out_key.resize(key_length);
  pread_exact(fd_, out_key.data(), key_length, read_position_);
  read_position_ += key_length;

  uint32_t value_length;
  pread_exact(fd_, &value_length, sizeof(value_length), read_position_);
  read_position_ += sizeof(value_length);
  // Key was deleted, so a tombstone marker exists instead of the value.
  if (value_length == UINT32_MAX) {
    out_value = std::nullopt;
  } else {
    std::string value(value_length, '\0');
    pread_exact(fd_, value.data(), value_length, read_position_);
    read_position_ += value_length;
    out_value = std::move(value);
  }

  return true;
}

const std::string &SSTableReader::min_key() const {
  return index_.front().first;
}

const std::string &SSTableReader::max_key() const {
  return index_.back().first;
}

} // namespace kv
