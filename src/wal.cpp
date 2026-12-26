#include "wal.hpp"
#include "io_utils.hpp"
#include "memtable.hpp"
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <expected>
#include <fcntl.h>
#include <format>
#include <optional>
#include <print>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <sys/types.h>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <zlib.h>

namespace {
constexpr uint8_t put_op = 0x01;
constexpr uint8_t remove_op = 0x02;

// Fold `size` bytes into a running CRC32. zlib treats a null pointer as a
// request for the initial CRC value, discarding the bytes hashed so far, and
// an empty `std::string_view` may hold one. Skip empty input so it leaves the
// checksum unchanged.
uint32_t update_crc(uint32_t crc, const void *data, std::size_t size) {
  if (size == 0) {
    return crc;
  }
  return crc32(crc, static_cast<const Bytef *>(data), size);
}

// Lengths must fit in a 32-bit prefix. The bounds are strict because SSTables
// store `UINT32_MAX` in place of a value's length to mark a tombstone, so a
// value of that size would read back as deleted.
static_assert(kv::WAL::max_key_size < UINT32_MAX);
static_assert(kv::WAL::max_value_size < UINT32_MAX);

void check_size(std::string_view field, std::size_t size,
                std::size_t max_size) {
  if (size > max_size) {
    throw std::invalid_argument(
        std::format("WAL {} size {} exceeds the maximum of {} bytes", field,
                    size, max_size));
  }
}

[[noreturn]] void throw_errno(const char *message) {
  throw std::system_error(errno, std::generic_category(), message);
}

off_t get_file_size(int fd) {
  struct stat file_info = {};
  if (fstat(fd, &file_info) == -1) {
    throw_errno("WAL fstat failed");
  }
  return file_info.st_size;
}

void sync_file(int fd) {
  while (fsync(fd) == -1) {
    if (errno != EINTR) {
      throw_errno("WAL fsync failed");
    }
  }
}

// Cut the log down to its first `size` bytes and sync the new length, so that
// the bytes removed cannot come back after a crash.
void truncate_log(int fd, off_t size) {
  while (ftruncate(fd, size) == -1) {
    if (errno != EINTR) {
      throw_errno("WAL ftruncate failed");
    }
  }
  sync_file(fd);
  // `O_APPEND` writes always go to the end of the file, but do not leave the
  // descriptor's offset pointing past it.
  if (lseek(fd, size, SEEK_SET) == -1) {
    throw_errno("WAL lseek failed");
  }
}

// Append `field` to `record` behind its 32-bit length prefix. The caller must
// have checked the field's size.
void append_field(std::string &record, std::string_view field) {
  const auto length = static_cast<uint32_t>(field.size());
  record.append(reinterpret_cast<const char *>(&length), sizeof(length));
  record.append(field);
}

struct Record {
  std::string key;
  std::optional<std::string> value; // Empty for a remove.
  uint64_t end_offset;
};

// Decode the record at `offset` in a log of `file_size` bytes. Return why the
// bytes there are not a valid record if they are corrupt, and throw if they
// cannot be read at all.
std::expected<Record, std::string_view> read_record(int fd, uint64_t offset,
                                                    uint64_t file_size) {
  uint32_t checksum = 0;

  // Read `size` bytes and add them to the checksum. Return false if the file
  // ends first. Comparing `size` with the bytes left, rather than adding it to
  // the offset, cannot overflow.
  const auto read_bytes = [&](void *data, std::size_t size) {
    if (size > file_size - offset) {
      return false;
    }
    kv::pread_exact(fd, data, size, static_cast<off_t>(offset));
    checksum = update_crc(checksum, data, size);
    offset += size;
    return true;
  };

  // Read a length prefix and the bytes it covers. The length is untrusted, so
  // allocate only once it is within the limit and the file is long enough.
  const auto read_field = [&](std::size_t max_size)
      -> std::expected<std::string, std::string_view> {
    uint32_t length = 0;
    if (!read_bytes(&length, sizeof(length))) {
      return std::unexpected("partial record");
    }
    if (length > max_size) {
      return std::unexpected("length out of bounds");
    }
    if (length > file_size - offset) {
      return std::unexpected("partial record");
    }
    std::string field(length, '\0');
    read_bytes(field.data(), field.size());
    return field;
  };

  uint8_t op_type = 0;
  if (!read_bytes(&op_type, sizeof(op_type))) {
    return std::unexpected("partial record");
  }
  if (op_type != put_op && op_type != remove_op) {
    return std::unexpected("unknown operation type");
  }

  auto key = read_field(kv::WAL::max_key_size);
  if (!key) {
    return std::unexpected(key.error());
  }

  // Only put operations include a value.
  std::optional<std::string> value;
  if (op_type == put_op) {
    auto field = read_field(kv::WAL::max_value_size);
    if (!field) {
      return std::unexpected(field.error());
    }
    value = std::move(*field);
  }

  // Keep the computed checksum, since reading the stored one updates it.
  const uint32_t computed_checksum = checksum;
  uint32_t stored_checksum = 0;
  if (!read_bytes(&stored_checksum, sizeof(stored_checksum))) {
    return std::unexpected("partial record");
  }
  if (computed_checksum != stored_checksum) {
    return std::unexpected("checksum mismatch");
  }
  return Record{std::move(*key), std::move(value), offset};
}
} // namespace

namespace kv {

WAL::WAL(const std::string &path) {
  fd_ = open(path.c_str(), O_RDWR | O_CREAT | O_APPEND, 0644);
  // May fail due to invalid path, no permissions, etc.
  if (fd_ == -1) {
    throw std::runtime_error("Failed to open file: " + path);
  }
}

WAL::~WAL() { close(fd_); }

void WAL::log_put(std::string_view key, std::string_view value) {
  check_size("key", key.size(), max_key_size);
  check_size("value", value.size(), max_value_size);

  std::string record;
  record.reserve(sizeof(put_op) + sizeof(uint32_t) + key.size() +
                 sizeof(uint32_t) + value.size() + sizeof(uint32_t));
  record.push_back(static_cast<char>(put_op));
  append_field(record, key);
  append_field(record, value);
  append_record(record);
}

void WAL::log_remove(std::string_view key) {
  check_size("key", key.size(), max_key_size);

  std::string record;
  record.reserve(sizeof(remove_op) + sizeof(uint32_t) + key.size() +
                 sizeof(uint32_t));
  record.push_back(static_cast<char>(remove_op));
  append_field(record, key);
  append_record(record);
}

void WAL::append_record(std::string &record) {
  if (failed_) {
    throw std::runtime_error(
        "WAL cannot accept writes: an earlier failed write was not removed");
  }

  // A crash can still cut the write short, so replay recomputes the checksum
  // to tell a complete record from a partial one.
  const uint32_t checksum = update_crc(0, record.data(), record.size());
  record.append(reinterpret_cast<const char *>(&checksum), sizeof(checksum));

  // Replay stops at the first partial record, so one left in place would hide
  // every record appended after it. Cut the log back to its old size if the
  // write fails, for example on a full disk. Do the same if only the sync
  // fails, since it is then unknown which bytes reached the disk.
  const off_t old_size = get_file_size(fd_);
  try {
    write_all(fd_, record.data(), record.size());
    sync_file(fd_);
  } catch (...) {
    try {
      truncate_log(fd_, old_size);
    } catch (...) { failed_ = true; }
    // Report the original error, even if the rollback failed as well.
    throw;
  }
}

void WAL::replay(Memtable &memtable) {
  const auto file_size = static_cast<uint64_t>(get_file_size(fd_));

  // Apply records from the start, moving `last_good_offset` past each one that
  // decodes cleanly:
  //   [good record][good record][corrupt suffix ...]
  //                             ^ last_good_offset
  // At the first corrupt record, cut the file back to `last_good_offset`.
  // Record boundaries come from the length prefixes, so nothing behind a
  // corrupt record can be located reliably. Leaving the suffix in place would
  // put later appends behind it, where the next replay could not reach them.
  uint64_t last_good_offset = 0;
  while (last_good_offset < file_size) {
    const auto record = read_record(fd_, last_good_offset, file_size);
    if (!record) {
      // Printing throws if stderr cannot be written, for example when it goes
      // to a file on a full disk. That must not stop the repair.
      try {
        std::println(
            stderr,
            "WAL replay: {} at offset {}, discarding the last {} bytes.",
            record.error(), last_good_offset, file_size - last_good_offset);
      } catch (const std::system_error &) {}
      truncate_log(fd_, static_cast<off_t>(last_good_offset));
      return;
    }

    if (record->value) {
      memtable.put(record->key, *record->value);
    } else {
      memtable.remove(record->key);
    }
    last_good_offset = record->end_offset;
  }
}

void WAL::clear() { truncate_log(fd_, 0); }
} // namespace kv
