// The configuration a user writes for one direct topic, and the choices it offers.
//
// Config contract (static constexpr members of a user struct):
//   kSubscribers    channel slots, 1..32
//   kGrant          buffers one subscriber may pin at once, >= 1
//   kWorking        loans the publisher application may hold at once, >= 1
//   kRing           descriptors per channel, power of two, >= kGrant
//   kBufferSize     bytes per buffer, multiple of the cache line
// Optional:
//   kPool           buffers in the pool; default: the isolation minimum
//   kIntegrity      Integrity the publisher process is developed to; default kQM
//   kSealPublished  true: a published buffer is read-only for the publisher too
//                   (kBufferSize must then be a multiple of kPageSize)
//   kOvercommit     true: accept kPool below the isolation minimum
//
// The rules the contract must satisfy are checked once, in config/traits.hpp.
#pragma once

#include <cstdint>

namespace zc::direct {

// How a subscriber wants its samples. Chosen per subscriber when it joins.
enum class Delivery : std::uint8_t {
  kQueue = 1,  // every sample in order; while the subscriber holds its whole
               // grant, new samples are dropped for it (and counted)
  kLatest = 2, // only the newest sample; a slow subscriber skips the ones it
               // was too slow for, but always gets the newest at take time
};

// Integrity level a publisher process is developed to. A subscriber that
// requires more may read the topic only through checked snapshots.
enum class Integrity : std::uint8_t { kQM = 0, kA = 1, kB = 2, kC = 3, kD = 4 };

} // namespace zc::direct
