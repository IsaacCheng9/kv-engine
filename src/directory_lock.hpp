#ifndef KV_ENGINE_DIRECTORY_LOCK_HPP
#define KV_ENGINE_DIRECTORY_LOCK_HPP

#include <stdexcept>
#include <string>

namespace kv {

// Thrown when another owner, in this process or a different one, already holds
// the data directory.
class DirectoryInUseError : public std::runtime_error {
public:
  using std::runtime_error::runtime_error;
};

// Owns a file descriptor and closes it on destruction. Moving transfers
// ownership, leaving the source holding -1 so that only one object closes it.
class FileDescriptor {
public:
  explicit FileDescriptor(int fd) noexcept : fd_(fd) {}
  ~FileDescriptor();

  FileDescriptor(const FileDescriptor &) = delete;
  FileDescriptor &operator=(const FileDescriptor &) = delete;
  FileDescriptor(FileDescriptor &&other) noexcept;
  FileDescriptor &operator=(FileDescriptor &&other) noexcept;

  [[nodiscard]] int get() const noexcept { return fd_; }

private:
  int fd_;
};

// Holds exclusive ownership of a data directory for the object's lifetime,
// using flock(2) on a LOCK file inside it. The kernel drops the lock when the
// descriptor closes, so a crashed owner never blocks the next one, and the
// contents of a leftover LOCK file carry no meaning beyond diagnostics.
class DirectoryLock {
public:
  // Throws `DirectoryInUseError` if the directory already has an owner, or
  // `std::system_error` (with errno) if the lock file cannot be opened or
  // locked. Failing to record the owner's PID is not an error.
  explicit DirectoryLock(const std::string &data_dir);

private:
  FileDescriptor fd_;
};

} // namespace kv

#endif // KV_ENGINE_DIRECTORY_LOCK_HPP
