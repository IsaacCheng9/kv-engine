#include "directory_lock.hpp"
#include "io_utils.hpp"
#include <array>
#include <cerrno>
#include <charconv>
#include <exception>
#include <fcntl.h>
#include <format>
#include <optional>
#include <string>
#include <sys/file.h>
#include <sys/types.h>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace {

int open_lock_file(const std::string &path) {
  // Omit O_TRUNC, since the file may belong to a live owner until flock()
  // says otherwise. O_CLOEXEC stops an exec'd child from inheriting the
  // descriptor, which would keep the directory locked after the owner exits.
  const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if (fd == -1) {
    const int error = errno;
    throw std::system_error(error, std::generic_category(),
                            std::format("Failed to open '{}'", path));
  }
  return fd;
}

// Return the PID on the first line of the lock file, or nullopt if there isn't
// a valid one. The PID may be stale, since a previous owner's entry remains
// until the current owner replaces it, or for good if that fails. Never throws
// on a failed read, because the PID only improves an error message and must not
// replace the contention error with another one.
std::optional<pid_t> read_owner_pid(int fd) {
  std::array<char, 32> buffer;
  const ssize_t size = ::read(fd, buffer.data(), buffer.size());
  if (size <= 0) {
    return std::nullopt;
  }

  pid_t pid = 0;
  const char *end = buffer.data() + size;
  const auto [parsed_end, error] = std::from_chars(buffer.data(), end, pid);
  const bool is_whole_line = parsed_end == end || *parsed_end == '\n';
  if (error != std::errc{} || !is_whole_line || pid <= 0) {
    return std::nullopt;
  }
  return pid;
}

// Replace the contents of the lock file with the current PID. Best effort: the
// PID only improves an error message, so a full disk must not stop the holder
// of the lock from opening its data.
void record_owner_pid(int fd) noexcept {
  try {
    // Truncate first so that no tail of a longer stale entry survives.
    if (::ftruncate(fd, 0) == -1) {
      return;
    }
    const std::string pid_line = std::format("{}\n", ::getpid());
    kv::write_all(fd, pid_line.data(), pid_line.size());
  } catch (const std::exception &) {
    // Continue without a recorded PID, as the lock itself is already held.
  }
}

} // namespace

namespace kv {

FileDescriptor::~FileDescriptor() {
  if (fd_ != -1) {
    ::close(fd_);
  }
}

FileDescriptor::FileDescriptor(FileDescriptor &&other) noexcept
    : fd_(std::exchange(other.fd_, -1)) {}

FileDescriptor &FileDescriptor::operator=(FileDescriptor &&other) noexcept {
  // Swap with a local, which closes the previous descriptor on return. Emptying
  // `other` first makes a self-move hand the descriptor straight back.
  FileDescriptor incoming(std::move(other));
  std::swap(fd_, incoming.fd_);
  return *this;
}

DirectoryLock::DirectoryLock(const std::string &data_dir)
    : fd_(open_lock_file(data_dir + "/LOCK")) {
  // Use flock() rather than fcntl() record locks. The latter belong to the
  // process, so a second owner in the same process would also succeed.
  while (::flock(fd_.get(), LOCK_EX | LOCK_NB) == -1) {
    const int error = errno;
    if (error == EINTR) {
      continue;
    }
    if (error == EWOULDBLOCK) {
      const auto pid = read_owner_pid(fd_.get());
      throw DirectoryInUseError(
          std::format("Data directory '{}' is already in use ({})", data_dir,
                      pid ? std::format("owner PID {}", *pid)
                          : std::string("owner PID unknown")));
    }
    throw std::system_error(error, std::generic_category(),
                            std::format("Failed to lock '{}/LOCK'", data_dir));
  }

  record_owner_pid(fd_.get());

  // Leave the file in place on release. Unlinking it would let one opener lock
  // the removed file while another creates and locks a new one.
}

} // namespace kv
