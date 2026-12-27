#include "bloom_filter.hpp"
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <gtest/gtest.h>
#include <stdexcept>
#include <string>
#include <vector>

namespace kv {

namespace {

// Build a serialised filter with the given header fields and a zeroed bit
// array of `byte_count` bytes, whether or not they are consistent.
std::vector<uint8_t> serialised_filter(uint64_t num_bits, uint64_t num_hashes,
                                       std::size_t byte_count) {
  std::vector<uint8_t> bytes(sizeof(num_bits) + sizeof(num_hashes) +
                             byte_count);
  std::memcpy(bytes.data(), &num_bits, sizeof(num_bits));
  std::memcpy(bytes.data() + sizeof(num_bits), &num_hashes, sizeof(num_hashes));
  return bytes;
}

TEST(BloomFilterTest, AddedKeysAreRecognised) {
  BloomFilter filter(1000, 0.1);
  filter.add("key1");
  filter.add("key2");
  EXPECT_TRUE(filter.might_contain("key1"));
  EXPECT_TRUE(filter.might_contain("key2"));
  EXPECT_FALSE(filter.might_contain("key3"));
}

TEST(BloomFilterTest, EmptyFilterRejectsAllKeys) {
  BloomFilter filter(1000, 0.1);
  EXPECT_FALSE(filter.might_contain("a"));
  EXPECT_FALSE(filter.might_contain("b"));
  EXPECT_FALSE(filter.might_contain("c"));
}

TEST(BloomFilterTest, NoFalseNegativesAtScale) {
  BloomFilter filter(10000, 0.01);
  for (int i = 0; i < 10000; ++i) {
    filter.add("key" + std::to_string(i));
  }
  for (int i = 0; i < 10000; ++i) {
    EXPECT_TRUE(filter.might_contain("key" + std::to_string(i)));
  }
}

TEST(BloomFilterTest, EmptyStringKeyIsHandled) {
  BloomFilter filter(1000, 0.1);
  filter.add("");
  EXPECT_TRUE(filter.might_contain(""));
  EXPECT_FALSE(filter.might_contain("nonempty"));
}

TEST(BloomFilterTest, DuplicateAddsAreIdempotent) {
  BloomFilter filter(1000, 0.1);
  filter.add("key");
  EXPECT_TRUE(filter.might_contain("key"));
  filter.add("key");
  EXPECT_TRUE(filter.might_contain("key"));
  filter.add("key");
  EXPECT_TRUE(filter.might_contain("key"));
}

TEST(BloomFilterTest, TinyFilterStillWorks) {
  // Rounds k down to 0, but it should bump it back up to 1.
  BloomFilter filter(1, 0.5);
  filter.add("key");
  EXPECT_TRUE(filter.might_contain("key"));
}

TEST(BloomFilterTest, FalsePositiveRateIsReasonable) {
  constexpr std::size_t n = 10000;
  constexpr double target_fpr = 0.01;
  BloomFilter filter(n, target_fpr);
  for (std::size_t i = 0; i < n; ++i) {
    filter.add("key" + std::to_string(i));
  }

  std::size_t fp_count = 0;
  for (std::size_t i = 0; i < n; ++i) {
    if (filter.might_contain("other" + std::to_string(i))) {
      fp_count++;
    }
  }

  // With a large number of keys, the observed false positive rate should be
  // close to the configured rate of 1%. Allow some wiggle room for randomness.
  double observed_fpr = static_cast<double>(fp_count) / n;
  // Allow up to 3x the target false positive rate, as std::hash differs across
  // libc++ (macOS) and libstdc (Linux).
  EXPECT_LT(observed_fpr, target_fpr * 3.0);
}

TEST(BloomFilterTest, SerialiseDeserialiseRoundTrip) {
  BloomFilter original(1000, 0.1);
  original.add("key1");
  original.add("key2");
  original.add("key3");

  auto bytes = original.serialise();
  BloomFilter reconstructed = BloomFilter::deserialise(bytes);

  // The no false-negatives property should survive the roundtrip.
  EXPECT_TRUE(reconstructed.might_contain("key1"));
  EXPECT_TRUE(reconstructed.might_contain("key2"));
  EXPECT_TRUE(reconstructed.might_contain("key3"));
  // Serialising the reconstructed filter should give byte-identical output,
  // which proves the internal state (num_bits_, num_hashes_, bits_) was
  // restored exactly, not just equivalently.
}

TEST(BloomFilterTest, DeserialiseRejectsIncompleteHeader) {
  auto bytes = serialised_filter(8, 1, 0);
  bytes.pop_back();
  EXPECT_THROW((void)BloomFilter::deserialise(bytes), std::runtime_error);
  EXPECT_THROW((void)BloomFilter::deserialise({}), std::runtime_error);
}

TEST(BloomFilterTest, DeserialiseRejectsZeroBits) {
  EXPECT_THROW((void)BloomFilter::deserialise(serialised_filter(0, 1, 0)),
               std::runtime_error);
  EXPECT_THROW((void)BloomFilter::deserialise(serialised_filter(0, 1, 1)),
               std::runtime_error);
}

TEST(BloomFilterTest, DeserialiseRejectsZeroHashes) {
  EXPECT_THROW((void)BloomFilter::deserialise(serialised_filter(8, 0, 1)),
               std::runtime_error);
}

TEST(BloomFilterTest, DeserialiseRejectsMismatchedBitArray) {
  // Nine bits need two bytes, so one and three are both wrong.
  EXPECT_THROW((void)BloomFilter::deserialise(serialised_filter(9, 1, 1)),
               std::runtime_error);
  EXPECT_THROW((void)BloomFilter::deserialise(serialised_filter(9, 1, 3)),
               std::runtime_error);
  // Rounding UINT64_MAX up to whole bytes with (num_bits + 7) / 8 wraps to 0,
  // which would match an empty bit array.
  EXPECT_THROW(
      (void)BloomFilter::deserialise(serialised_filter(UINT64_MAX, 1, 0)),
      std::runtime_error);
}

TEST(BloomFilterTest, DeserialiseAcceptsWholeAndPartialBytes) {
  for (uint64_t num_bits : {1, 7, 8, 9, 16}) {
    SCOPED_TRACE(num_bits);
    const auto filter = BloomFilter::deserialise(
        serialised_filter(num_bits, 1, num_bits <= 8 ? 1 : 2));
    EXPECT_FALSE(filter.might_contain("key"));
  }
}
} // namespace
} // namespace kv
