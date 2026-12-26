#include "wal.hpp"
#include "io_utils.hpp"
#include "memtable.hpp"
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <format>
#include <print>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/types.h>
#include <system_error>
#include <unistd.h>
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

// A length of `UINT32_MAX` or more could not be stored in a length prefix.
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
  if (ftruncate(fd, size) == -1) {
    throw_errno("WAL ftruncate failed");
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

// Complete `record` with its checksum, then write and sync it. A crash can
// still cut the write short, so replay recomputes the checksum to tell a
// complete record from a partial one.
void append_record(int fd, std::string &record) {
  const uint32_t checksum = update_crc(0, record.data(), record.size());
  record.append(reinterpret_cast<const char *>(&checksum), sizeof(checksum));
  kv::write_all(fd, record.data(), record.size());
  sync_file(fd);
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
  append_record(fd_, record);
}

void WAL::log_remove(std::string_view key) {
  check_size("key", key.size(), max_key_size);

  std::string record;
  record.reserve(sizeof(remove_op) + sizeof(uint32_t) + key.size() +
                 sizeof(uint32_t));
  record.push_back(static_cast<char>(remove_op));
  append_field(record, key);
  append_record(fd_, record);
}

void WAL::replay(Memtable &memtable) {
  lseek(fd_, 0, SEEK_SET);

  while (true) {
    // Compute the checksum so we can compare it to the stored checksum at the
    // end of the record. This allows us to detect if a record is truncated due
    // to a crash during write.
    uint32_t checksum = 0;

    uint8_t op_type;
    if (read_all(fd_, &op_type, sizeof(op_type)) < sizeof(op_type)) {
      break;
    }
    checksum = update_crc(checksum, &op_type, sizeof(op_type));

    uint32_t key_length;
    if (read_all(fd_, &key_length, sizeof(key_length)) < sizeof(key_length)) {
      break;
    }
    checksum = update_crc(checksum, &key_length, sizeof(key_length));

    std::string key(key_length, '\0');
    if (read_all(fd_, key.data(), key.size()) < key.size()) {
      break;
    }
    checksum = update_crc(checksum, key.data(), key.size());

    // Only put operations include a value.
    if (op_type == put_op) {
      uint32_t value_length;
      if (read_all(fd_, &value_length, sizeof(value_length)) <
          sizeof(value_length)) {
        break;
      }
      checksum = update_crc(checksum, &value_length, sizeof(value_length));

      std::string value(value_length, '\0');
      if (read_all(fd_, value.data(), value.size()) < value.size()) {
        break;
      }
      checksum = update_crc(checksum, value.data(), value.size());

      // Read and verify checksum.
      uint32_t stored_checksum;
      if (read_all(fd_, &stored_checksum, sizeof(stored_checksum)) <
          sizeof(stored_checksum)) {
        break;
      }
      if (checksum != stored_checksum) {
        std::println(
            stderr, "WAL replay: checksum mismatch, stopping at corrupt node.");
        break;
      }

      memtable.put(std::move(key), std::move(value));
    } else if (op_type == remove_op) {
      // Read and verify checksum.
      uint32_t stored_checksum;
      if (read_all(fd_, &stored_checksum, sizeof(stored_checksum)) <
          sizeof(stored_checksum)) {
        break;
      }
      if (checksum != stored_checksum) {
        std::println(
            stderr, "WAL replay: checksum mismatch, stopping at corrupt node.");
        break;
      }

      memtable.remove(std::move(key));
    } else {
      throw std::runtime_error(
          std::format("Unknown operation type in WAL: {}", op_type));
    }
  }
}

void WAL::clear() { truncate_log(fd_, 0); }
} // namespace kv
