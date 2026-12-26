// Tests for exclusive data-directory ownership. Two engines on one directory
// share the WAL and allocate the same SSTable IDs, so the second owner must be
// rejected before it touches any file. The contract:
//   - A second Engine on a directory that is already open throws
//     kv::DirectoryInUseError (a std::runtime_error), whether the first owner
//     is in the same process or another one
//   - The failed open leaves every file in the directory unchanged
//   - Destroying the owning Engine releases the directory
//   - The rejection names the owner's PID when the LOCK file holds a valid one
#include "directory_lock.hpp"
#include "engine.hpp"
#include "test_utils.hpp"
#include <cerrno>
#include <csignal>
#include <dlfcn.h>
#include <fcntl.h>
#include <filesystem>
#include <format>
#include <fstream>
#include <gtest/gtest.h>
#include <iterator>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/file.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <system_error>
#include <type_traits>
#include <unistd.h>
#include <utility>

namespace {

// How many of the next calls to a function to fail, and the errno to set.
struct PendingFailures {
  int count = 0;
  int error = 0;

  // Set errno and return true if the current call should fail.
  bool take() noexcept {
    if (count == 0) {
      return false;
    }
    --count;
    errno = error;
    return true;
  }
};

PendingFailures flock_failures;
PendingFailures ftruncate_failures;

// Fail the next `count` calls to one function, and cancel any that are left
// when the scope ends so that they can't affect a later test.
class FailureInjector {
public:
  FailureInjector(PendingFailures &pending, int count, int error)
      : pending_(pending) {
    pending_ = {.count = count, .error = error};
  }

  ~FailureInjector() { pending_ = {}; }

  FailureInjector(const FailureInjector &) = delete;
  FailureInjector &operator=(const FailureInjector &) = delete;

private:
  PendingFailures &pending_;
};

} // namespace

// Stand in for system calls in the engine library, which is linked statically,
// so that tests can force errors a real file system rarely returns. Forward
// every other call to the real function. The exception specifications copy the
// system headers', which differ between platforms.
extern "C" int flock(int fd, int operation) noexcept(noexcept(::flock(0, 0))) {
  if (flock_failures.take()) {
    return -1;
  }
  static const auto real_flock =
      reinterpret_cast<int (*)(int, int)>(dlsym(RTLD_NEXT, "flock"));
  return real_flock(fd, operation);
}

extern "C" int ftruncate(int fd,
                         off_t length) noexcept(noexcept(::ftruncate(0, 0))) {
  if (ftruncate_failures.take()) {
    return -1;
  }
  static const auto real_ftruncate =
      reinterpret_cast<int (*)(int, off_t)>(dlsym(RTLD_NEXT, "ftruncate"));
  return real_ftruncate(fd, length);
}

namespace kv {

namespace {

static_assert(std::is_base_of_v<std::runtime_error, DirectoryInUseError>,
              "Callers that only catch std::runtime_error must still see it");

std::string read_file(const std::string &path) {
  std::ifstream file(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(file), {}};
}

// Map every regular file in `dir` to its contents, so a test can check that a
// rejected open left the directory exactly as it was.
std::map<std::string, std::string>
snapshot_files(const std::filesystem::path &dir) {
  std::map<std::string, std::string> files;
  for (const auto &entry : std::filesystem::directory_iterator(dir)) {
    if (entry.is_regular_file()) {
      files[entry.path().filename().string()] =
          read_file(entry.path().string());
    }
  }
  return files;
}

// Replace the contents of `path` in place, keeping the same inode so that any
// lock held on the file still applies.
void write_file(const std::string &path, std::string_view contents) {
  std::ofstream file(path, std::ios::binary | std::ios::trunc);
  file << contents;
}

// Try to lock `data_dir` and return the DirectoryInUseError message, or nullopt
// if the lock was acquired.
std::optional<std::string> rejection_message(const std::string &data_dir) {
  try {
    const DirectoryLock lock(data_dir);
  } catch (const DirectoryInUseError &e) { return e.what(); }
  return std::nullopt;
}

// Make every write that would grow a file fail with EFBIG while in scope, as a
// portable stand-in for a full disk. Keep the scope small, because the limit
// applies to the whole process, including any test output sent to a file.
class FileGrowthBlocker {
public:
  FileGrowthBlocker() {
    if (getrlimit(RLIMIT_FSIZE, &previous_limit_) == -1) {
      throw std::system_error(errno, std::generic_category(), "getrlimit");
    }
    // Ignore SIGXFSZ, which would otherwise kill the process on such a write.
    previous_handler_ = std::signal(SIGXFSZ, SIG_IGN);
    rlimit blocked = previous_limit_;
    blocked.rlim_cur = 0;
    if (setrlimit(RLIMIT_FSIZE, &blocked) == -1) {
      const int error = errno;
      std::signal(SIGXFSZ, previous_handler_);
      throw std::system_error(error, std::generic_category(), "setrlimit");
    }
  }

  ~FileGrowthBlocker() {
    setrlimit(RLIMIT_FSIZE, &previous_limit_);
    std::signal(SIGXFSZ, previous_handler_);
  }

  FileGrowthBlocker(const FileGrowthBlocker &) = delete;
  FileGrowthBlocker &operator=(const FileGrowthBlocker &) = delete;

private:
  rlimit previous_limit_{};
  void (*previous_handler_)(int) = SIG_DFL;
};

std::string current_pid_line() { return std::format("{}\n", getpid()); }

TEST(EngineOwnershipTest, SecondEngineInSameProcessIsRejected) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();

  Engine owner(data_dir);
  EXPECT_THROW(Engine second(data_dir), DirectoryInUseError);
}

TEST(EngineOwnershipTest, RejectedOpenLeavesFilesAndOwnerUntouched) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();
  // 10 bytes: each 10-byte put below flushes an SSTable, so the directory
  // holds both a WAL and SSTables when the second open is attempted.
  Engine owner(data_dir, 10);
  owner.put("key1", "value1");
  owner.put("key2", "value2");
  owner.put("key3", "v3"); // 6 bytes, so this stays in the memtable and WAL.
  const auto files_before = snapshot_files(dir.path());

  EXPECT_THROW(Engine second(data_dir, 10), DirectoryInUseError);

  EXPECT_EQ(snapshot_files(dir.path()), files_before);
  // The owner keeps working - an intruder that shared the WAL or reused
  // SSTable IDs would surface here as a wrong or missing value.
  owner.put("key4", "value4");
  EXPECT_EQ(owner.get("key1"), "value1");
  EXPECT_EQ(owner.get("key3"), "v3");
  EXPECT_EQ(owner.get("key4"), "value4");
}

TEST(EngineOwnershipTest, DirectoryCanBeReopenedAfterOwnerIsDestroyed) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();

  {
    Engine owner(data_dir);
    owner.put("key1", "value1");
  }

  Engine reopened(data_dir);
  EXPECT_EQ(reopened.get("key1"), "value1");
}

TEST(EngineOwnershipTest, EnginesOnDifferentDirectoriesCoexist) {
  const test::TempDir first_dir;
  const test::TempDir second_dir;

  Engine first(first_dir.path().string());
  Engine second(second_dir.path().string());
  first.put("key", "first");
  second.put("key", "second");

  EXPECT_EQ(first.get("key"), "first");
  EXPECT_EQ(second.get("key"), "second");
}

TEST(EngineOwnershipTest, SecondEngineInChildProcessIsRejected) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();
  Engine owner(data_dir);

  // Exit codes from the child, which must not run destructors or gtest
  // assertions: the parent's Engine and TempDir exist in its copied memory.
  constexpr int rejected = 0;
  constexpr int opened = 1;
  constexpr int other_error = 2;

  const pid_t pid = fork();
  ASSERT_NE(pid, -1) << "fork failed";
  if (pid == 0) {
    // The lock must be checked before the Engine starts its compaction
    // thread. Creating threads after a multi-threaded fork is unsupported, so
    // a missing lock fails here rather than passing by accident.
    int code = opened;
    try {
      Engine intruder(data_dir);
    } catch (const DirectoryInUseError &) { code = rejected; } catch (...) {
      code = other_error;
    }
    _exit(code);
  }

  int status = 0;
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status)) << "Child did not exit normally";
  EXPECT_EQ(WEXITSTATUS(status), rejected)
      << "1 means the child opened the directory, 2 means another error";
}

TEST(EngineOwnershipTest, FailedStartupReleasesDirectory) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();
  // A directory in place of the WAL file makes opening it fail, which happens
  // after the lock has been acquired.
  std::filesystem::create_directory(dir.file("wal.log"));
  EXPECT_THROW(Engine unusable(data_dir), std::runtime_error);
  ASSERT_TRUE(std::filesystem::exists(dir.file("LOCK")));

  EXPECT_NO_THROW(const DirectoryLock lock(data_dir));
}

TEST(DirectoryLockTest, RejectionNamesDirectoryAndOwnerPid) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();

  const DirectoryLock owner(data_dir);
  EXPECT_EQ(read_file(dir.file("LOCK")), current_pid_line());

  EXPECT_EQ(rejection_message(data_dir),
            std::format("Data directory '{}' is already in use (owner PID {})",
                        data_dir, getpid()));
}

TEST(DirectoryLockTest, RejectionToleratesInvalidPid) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();
  const DirectoryLock owner(data_dir);

  const std::string too_large(100, '9');
  for (const std::string_view contents :
       {"", "\n", "garbage\n", "123abc\n", "-5\n", "0\n", too_large.c_str()}) {
    SCOPED_TRACE(std::format("LOCK contains '{}'", contents));
    write_file(dir.file("LOCK"), contents);

    EXPECT_EQ(
        rejection_message(data_dir),
        std::format("Data directory '{}' is already in use (owner PID unknown)",
                    data_dir));
    // The rejected opener must not repair or replace the owner's file.
    EXPECT_EQ(read_file(dir.file("LOCK")), contents);
  }
}

TEST(DirectoryLockTest, FailureToRecordPidStillAcquiresLock) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();

  std::optional<DirectoryLock> owner;
  {
    const FileGrowthBlocker blocker;
    ASSERT_NO_THROW(owner.emplace(data_dir));
  }
  ASSERT_EQ(read_file(dir.file("LOCK")), "") << "The PID write did not fail";

  EXPECT_EQ(
      rejection_message(data_dir),
      std::format("Data directory '{}' is already in use (owner PID unknown)",
                  data_dir));
}

TEST(DirectoryLockTest, FailureToClearStalePidStillAcquiresLock) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();
  write_file(dir.file("LOCK"), "123\n");

  const FailureInjector injector(ftruncate_failures, 1, EIO);
  const DirectoryLock owner(data_dir);
  EXPECT_EQ(ftruncate_failures.count, 0);

  // The previous owner's PID remains, so the message names the wrong process,
  // but the directory is still protected.
  EXPECT_EQ(rejection_message(data_dir),
            std::format("Data directory '{}' is already in use (owner PID 123)",
                        data_dir));
}

TEST(DirectoryLockTest, DeadOwnerDoesNotBlockNextOwner) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();

  // Exit without running destructors, as a crashed owner would.
  const pid_t pid = fork();
  ASSERT_NE(pid, -1) << "fork failed";
  if (pid == 0) {
    try {
      const DirectoryLock lock(data_dir);
      _exit(0);
    } catch (...) { _exit(1); }
  }
  int status = 0;
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  ASSERT_EQ(read_file(dir.file("LOCK")), std::format("{}\n", pid));

  const DirectoryLock lock(data_dir);
  EXPECT_EQ(read_file(dir.file("LOCK")), current_pid_line());
}

TEST(DirectoryLockTest, LongerStaleContentIsFullyReplaced) {
  const test::TempDir dir;
  write_file(dir.file("LOCK"), std::string(100, '9') + "\nstale line\n");

  const DirectoryLock lock(dir.path().string());
  EXPECT_EQ(read_file(dir.file("LOCK")), current_pid_line());
}

TEST(DirectoryLockTest, ReleaseKeepsLockFile) {
  const test::TempDir dir;
  { const DirectoryLock lock(dir.path().string()); }
  EXPECT_TRUE(std::filesystem::exists(dir.file("LOCK")));
}

TEST(DirectoryLockTest, MoveTransfersOwnership) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();
  static_assert(!std::is_copy_constructible_v<DirectoryLock>);
  static_assert(!std::is_copy_assignable_v<DirectoryLock>);

  {
    std::optional<DirectoryLock> source(std::in_place, data_dir);
    const DirectoryLock target(std::move(*source));
    // Destroying the moved-from lock must not release the directory.
    source.reset();
    EXPECT_TRUE(rejection_message(data_dir).has_value());
  }
  EXPECT_FALSE(rejection_message(data_dir).has_value());
}

TEST(DirectoryLockTest, MoveAssignmentReleasesPreviousDirectory) {
  const test::TempDir first_dir;
  const test::TempDir second_dir;
  const std::string first = first_dir.path().string();
  const std::string second = second_dir.path().string();

  DirectoryLock lock(first);
  // Keep the source alive, so that the release cannot come from its destructor.
  DirectoryLock source(second);
  lock = std::move(source);
  EXPECT_FALSE(rejection_message(first).has_value());
  EXPECT_TRUE(rejection_message(second).has_value());
}

TEST(DirectoryLockTest, SelfMoveAssignmentKeepsOwnership) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();

  DirectoryLock lock(data_dir);
  // Go through a reference, as compilers warn about a direct self-move.
  DirectoryLock &alias = lock;
  lock = std::move(alias);
  EXPECT_TRUE(rejection_message(data_dir).has_value());
}

TEST(DirectoryLockTest, DescriptorIsClosedOnExec) {
  const test::TempDir dir;
  const DirectoryLock lock(dir.path().string());
  struct stat lock_file = {};
  ASSERT_EQ(stat(dir.file("LOCK").c_str(), &lock_file), 0);

  // Find the lock's descriptor by inode, as DirectoryLock does not expose it.
  // New descriptors take the lowest free number, so it is within this range.
  int matches = 0;
  for (int fd = 0; fd < 1024; ++fd) {
    struct stat open_file = {};
    if (fstat(fd, &open_file) == 0 && open_file.st_dev == lock_file.st_dev &&
        open_file.st_ino == lock_file.st_ino) {
      ++matches;
      const int flags = fcntl(fd, F_GETFD);
      ASSERT_NE(flags, -1);
      EXPECT_TRUE(flags & FD_CLOEXEC);
    }
  }
  EXPECT_EQ(matches, 1);
}

TEST(DirectoryLockTest, MissingDirectoryIsNotReportedAsInUse) {
  const test::TempDir dir;
  try {
    const DirectoryLock lock(dir.file("missing"));
    FAIL() << "Locked a directory that does not exist";
  } catch (const std::system_error &e) {
    EXPECT_EQ(e.code(), std::errc::no_such_file_or_directory);
    EXPECT_NE(std::string(e.what()).find(dir.file("missing/LOCK")),
              std::string::npos);
  }
}

TEST(DirectoryLockTest, InterruptedLockIsRetried) {
  const test::TempDir dir;
  const std::string data_dir = dir.path().string();

  const FailureInjector injector(flock_failures, 2, EINTR);
  const DirectoryLock lock(data_dir);

  EXPECT_EQ(flock_failures.count, 0);
  EXPECT_TRUE(rejection_message(data_dir).has_value());
}

TEST(DirectoryLockTest, FailedLockIsNotReportedAsInUse) {
  const test::TempDir dir;

  const FailureInjector injector(flock_failures, 1, ENOLCK);
  try {
    const DirectoryLock lock(dir.path().string());
    FAIL() << "Continued without holding the lock";
  } catch (const std::system_error &e) {
    EXPECT_EQ(e.code(), std::errc::no_lock_available);
    EXPECT_NE(std::string(e.what()).find("Failed to lock"), std::string::npos);
  }
  EXPECT_EQ(read_file(dir.file("LOCK")), "");
}

} // namespace

} // namespace kv
