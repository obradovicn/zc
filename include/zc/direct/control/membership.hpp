// Which subscriber incarnation sits in which slot of a publisher, and in what
// phase (see ChannelPhase): the slot's epoch, the status word subscribers
// read, and the masks of serving, joining and sleepy slots. It reads the
// subscriber's block (join, leave, options) and writes only the publisher's
// own block. It knows nothing of rings or buffers: the caller takes those
// back when a slot closes.
//
// Threading: the publisher's thread.
#pragma once

#include <array>
#include <cstdint>

#include "zc/core/types.hpp"
#include "zc/direct/common/basics.hpp"
#include "zc/direct/config/traits.hpp"
#include "zc/direct/memory/layout.hpp"
#include "zc/direct/memory/words.hpp"

namespace zc::direct {

template <class Cfg> class Membership {
  using Tr = Traits<Cfg>;
  using L  = Layout<Cfg>;

public:
  using Block           = typename L::PublisherBlock;
  using SubscriberBlock = typename L::SubscriberBlock;

  enum class Admission : std::uint8_t {
    kPending,     // the subscriber has not joined yet
    kAdmitted,    // it is serving now
    kBadDelivery, // it asked for a delivery that does not exist
  };

  explicit Membership(Block *block) : block_(block) {}

  // Every slot starts closed. Epochs go on across publishers: they continue
  // from what the previous publisher left in the status words.
  void restart() {
    for (unsigned c = 0; c < Tr::kSubscribers; ++c) {
      auto &status   = block_->channel[c].status;
      slot_[c].epoch = status_epoch(status.load(std::memory_order_relaxed));
      status.store(channel_status(slot_[c].epoch, ChannelPhase::kClosed),
                   std::memory_order_relaxed);
    }
  }

  // The publisher is going away: serving slots are stopped (the subscriber
  // may still take what was delivered), all others closed.
  void stop_all() {
    for (unsigned c = 0; c < Tr::kSubscribers; ++c) {
      const ChannelPhase phase =
          slot_[c].phase == ChannelPhase::kServing ? ChannelPhase::kStopped : ChannelPhase::kClosed;
      block_->channel[c].status.store(channel_status(slot_[c].epoch, phase),
                                      std::memory_order_release);
    }
  }

  // A new incarnation takes the slot; returns the epoch it must quote to join.
  std::uint32_t open(unsigned slot, const SubscriberBlock *sub) {
    Slot &s = slot_[slot];

    std::uint32_t epoch = s.epoch + 1;
    if (epoch == 0)
      epoch = 1;

    s.sub   = sub;
    s.epoch = epoch;
    s.phase = ChannelPhase::kOpen;

    block_->channel[slot].status.store(channel_status(epoch, ChannelPhase::kOpen),
                                       std::memory_order_release);
    open_ |= bit(slot);

    return epoch;
  }

  // Serves the slot if its subscriber joined. `delivery` is what it asked for.
  ZC_COLD Admission admit(unsigned slot, Delivery &delivery) {
    Slot &s = slot_[slot];
    if (s.sub->join_epoch.load(std::memory_order_acquire) != s.epoch)
      return Admission::kPending;

    const std::uint32_t asked = s.sub->delivery.load(std::memory_order_relaxed);
    if (asked != static_cast<std::uint32_t>(Delivery::kQueue) &&
        asked != static_cast<std::uint32_t>(Delivery::kLatest))
      return Admission::kBadDelivery;

    delivery = static_cast<Delivery>(asked);
    if (s.sub->wakeups.load(std::memory_order_relaxed) != 0)
      wakeups_ |= bit(slot);

    s.phase = ChannelPhase::kServing;
    block_->channel[slot].status.store(channel_status(s.epoch, ChannelPhase::kServing),
                                       std::memory_order_release);
    open_ &= ~bit(slot);
    serving_ |= bit(slot);

    return Admission::kAdmitted;
  }

  // Ends the incarnation in `phase` (closed, or faulted).
  ZC_COLD void close(unsigned slot, ChannelPhase phase) {
    Slot &s = slot_[slot];

    s.sub   = nullptr;
    s.phase = phase;

    block_->channel[slot].status.store(channel_status(s.epoch, phase), std::memory_order_release);
    serving_ &= ~bit(slot);
    open_ &= ~bit(slot);
    wakeups_ &= ~bit(slot);
  }

  // The serving subscriber announced it leaves.
  bool left(unsigned slot) const {
    return slot_[slot].sub->leave_epoch.load(std::memory_order_acquire) == slot_[slot].epoch;
  }

  // The serving subscriber may be asleep in wait_for().
  bool sleeping(unsigned slot) const {
    return slot_[slot].sub->sleeping.load(std::memory_order_relaxed) != 0;
  }

  bool slot_free(unsigned slot) const {
    return slot_[slot].phase == ChannelPhase::kClosed ||
           slot_[slot].phase == ChannelPhase::kFaulted;
  }

  ChannelPhase  phase(unsigned slot) const { return slot_[slot].phase; }
  std::uint32_t epoch(unsigned slot) const { return slot_[slot].epoch; }

  Mask serving() const { return serving_; }
  Mask joining() const { return open_; }
  Mask wakeups() const { return wakeups_; }

private:
  struct Slot {
    const SubscriberBlock *sub   = nullptr;
    ChannelPhase           phase = ChannelPhase::kClosed;
    std::uint32_t          epoch = 0;
  };

  Block                             *block_;
  std::array<Slot, Tr::kSubscribers> slot_{};

  Mask serving_ = 0;
  Mask open_    = 0;
  Mask wakeups_ = 0;
};

} // namespace zc::direct
