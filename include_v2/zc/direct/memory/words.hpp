// The words that parties exchange through shared memory, and their encodings.
//
// Every word has exactly one writer. What a word means is fixed here; where it lives is memory/layout.hpp.
//
// This is v2: it takes the place of include/zc/direct/memory/words.hpp when include_v2/ comes before include/
// on the include path. The original has one exception, the mailbox word of latest delivery, which the publisher
// and the subscriber both write. Here each of them has a word of its own instead: see pack_offer().
#pragma once

#include <cstdint>

namespace zc::direct {

inline constexpr std::uint32_t kMagic         = 0x5A44'5632; // "ZDV2"
inline constexpr std::uint32_t kLayoutVersion = 4;

// Each slot counts the samples addressed to it, so that its subscriber can tell what
// it missed. (What Sample::seq() returns is another number: PublisherBlock::seq.)
// Queue delivery does it without an extra cache line: the tag of each
// descriptor says how many samples the subscriber missed right before it
// (almost always 0). Only a gap this large or larger makes the publisher write
// the exact count into Slot::seq.
inline constexpr std::uint16_t kLongGap = 0xFFFF;

enum class ObjectKind : std::uint32_t {
  kPublisherBlock  = 1,
  kPool            = 2,
  kSubscriberBlock = 3,
};

// Publisher lifecycle as subscribers see it.
enum class BlockState : std::uint32_t { kInitialising = 0, kReady = 1, kClosed = 2 };

// Slot lifecycle as subscribers see it.
enum class SlotPhase : std::uint32_t {
  kClosed  = 0, // no subscriber incarnation attached
  kOpen    = 1, // attached; waiting for the subscriber to join
  kServing = 2, // joined: samples flow
  kFaulted = 3, // the subscriber broke the protocol; it was cut off
  kStopped = 4, // the publisher stopped while serving: what it delivered stays
                // valid (nobody takes it back), nothing new comes
};

// A slot's lifecycle in one word, (epoch << 32) | SlotPhase: a
// subscriber checks both with one load whenever it finds nothing to take.
constexpr std::uint64_t slot_status(std::uint32_t epoch, SlotPhase phase) {
  return (std::uint64_t{epoch} << 32) | static_cast<std::uint32_t>(phase);
}

constexpr std::uint32_t status_epoch(std::uint64_t status) {
  return static_cast<std::uint32_t>(status >> 32);
}

// Latest delivery hands one descriptor over with three 64-bit words of the same form,
// (the slot's count << 16) | descriptor id:
//
//   Slot::offer              publisher    the sample that may be claimed
//   SubscriberBlock::claim   subscriber   the last offer it claimed
//   Slot::granted            publisher    the last claim it accepted late: while it took the offer back
//
// 0 means nothing; the count starts at 1, so an offer is never 0. How they are used: SlotTx::settle_offer()
// and Subscriber::claim_offer().
//
// kClosing is set in `offer` while the publisher takes it back. Descriptor ids are below it (Traits: kRing).
inline constexpr std::uint64_t kClosing = 0x8000;

constexpr std::uint64_t pack_offer(std::uint16_t desc, std::uint64_t seq) {
  return (seq << 16) | desc;
}

constexpr std::uint16_t offer_desc(std::uint64_t v) {
  return static_cast<std::uint16_t>(v & 0xFFFF);
}

constexpr std::uint64_t offer_seq(std::uint64_t v) {
  return v >> 16;
}

} // namespace zc::direct
