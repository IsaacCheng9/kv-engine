#ifndef KV_ENGINE_WAL_HPP
#define KV_ENGINE_WAL_HPP

#include <cstddef>
#include <string>
#include <string_view>

namespace kv {

class Memtable;

class WAL {
public:
  // Largest key and value the log accepts. Records store lengths as 32-bit
  // prefixes, so the limits must stay below `UINT32_MAX`.
  static constexpr std::size_t max_key_size = 1024 * 1024;        // 1 MiB
  static constexpr std::size_t max_value_size = 64 * 1024 * 1024; // 64 MiB

  explicit WAL(const std::string &path);
  ~WAL();

  // Non-copyable and non-movable: owns a raw file descriptor, so a copy or
  // move would double-close on destruction.
  WAL(const WAL &) = delete;
  WAL &operator=(const WAL &) = delete;
  WAL(WAL &&) = delete;
  WAL &operator=(WAL &&) = delete;

  // Append one record and sync it to disk before returning. Both log methods
  // throw `std::invalid_argument`, leaving the log untouched, if the key or
  // value exceeds its limit. They throw `std::system_error` if the write or
  // sync fails, in which case the log may hold all, part, or none of the
  // record.
  void log_put(std::string_view key, std::string_view value);
  void log_remove(std::string_view key);

  // Apply every intact record to `memtable`, in the order it was logged.
  //
  // Stop at the first corrupt record - one that is partial, has an unknown
  // operation type, has a length over the limits, or fails its checksum - and
  // truncate the file there, so that later writes can be replayed. This
  // permanently discards everything from the corrupt record onwards. A log
  // with no corruption is not modified.
  //
  // Throws `std::system_error` or `std::runtime_error` on an I/O error. A
  // failure to read is never treated as corruption, so it does not truncate
  // the log. `memtable` may already hold some of the records.
  void replay(Memtable &memtable);

  // Empty the log and sync the change. Throws `std::system_error` on failure,
  // in which case the old records may or may not still be there.
  void clear();

private:
  int fd_;
};
} // namespace kv

#endif
