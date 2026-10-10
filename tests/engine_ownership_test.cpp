// Tests for exclusive data-directory ownership. Two engines on one directory
// share the WAL and allocate the same SSTable IDs, so the second owner must be
// rejected before it touches any file. The contract:
//   - A second Engine on a directory that is already open throws
//     kv::DirectoryInUseError (a std::runtime_error), whether the first owner
//     is in the same process or another one
//   - The failed open leaves every file in the directory unchanged
//   - Destroying the owning Engine releases the directory
#include "engine.hpp"
#include "test_utils.hpp"
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <gtest/gtest.h>
#include <map>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <type_traits>
#include <unistd.h>

namespace kv {

namespace {

static_assert(std::is_base_of_v<std::runtime_error, DirectoryInUseError>,
              "Callers that only catch std::runtime_error must still see it");

// Map every regular file in `dir` to its size, so a test can check that a
// rejected open left the directory exactly as it was.
std::map<std::string, std::uintmax_t>
snapshot_files(const std::filesystem::path &dir) {
  std::map<std::string, std::uintmax_t> files;
  for (const auto &entry : std::filesystem::directory_iterator(dir)) {
    if (entry.is_regular_file()) {
      files[entry.path().filename().string()] = entry.file_size();
    }
  }
  return files;
}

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

} // namespace

} // namespace kv
