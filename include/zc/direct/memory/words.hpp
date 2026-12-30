// The words that parties exchange through shared memory, and their encodings.
//
// Every word has exactly one writer (the mailbox word is the one exception: its two parties only exchange it).
// What a word means is fixed here; where it lives is memory/layout.hpp.
#pragma once

#include <cstdint>

namespace zc::direct {

inline constexpr std::uint32_t kMagic         = 0x5A44'5632; // "ZDV2"
inline constexpr std::uint32_t kLayoutVersion = 3;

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
  kMailbox         = 4,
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

// Latest delivery hands one descriptor over through a 64-bit mailbox word:
// (the slot's count << 16) | descriptor id. 0 means empty; the count starts
// at 1, so a full mailbox is never 0.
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
