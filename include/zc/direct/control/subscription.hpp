// One subscriber incarnation's side of the join protocol: it meets the
// publisher (checks type, integrity, incarnation), quotes the epoch to join,
// follows its slot's status word while serving, and announces its leave. It reads
// the publisher's block and writes only the subscriber's own block.
//
// It knows nothing of rings or buffers: whether something waits to be taken
// is told by the caller, as a callable, where the lifecycle needs it.
#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>

#include "zc/direct/config/traits.hpp"
#include "zc/direct/control/subscriber_state.hpp"
#include "zc/direct/memory/checked_load.hpp"
#include "zc/direct/memory/layout.hpp"

namespace zc::direct {

template <class Cfg> class Subscription {
  using L = Layout<Cfg>;

public:
  struct Terms {
    const typename L::PublisherBlock *block = nullptr; // read-only
    typename L::SubscriberBlock      *own   = nullptr; // this incarnation's

    unsigned                          slot         = 0;
    std::uint32_t                     epoch        = 0;       // when already known
    const std::atomic<std::uint32_t> *epoch_source = nullptr; // ... or later

    std::uint64_t type_id             = 0; // 0: accept any type
    Integrity     zero_copy_integrity = Integrity::kQM;
  };

  explicit Subscription(const Terms &t) : t_(t) {}

  SubscriberState state() const { return state_; }
  Refusal         refusal() const { return refusal_; }
  std::uint32_t   epoch() const { return epoch_; }
  std::uint32_t   incarnation() const { return incarnation_; }
  Integrity       publisher_integrity() const { return publisher_integrity_; }
  bool            zero_copy_allowed() const { return zero_copy_; }

  void refuse(Refusal r) {
    refusal_ = r;
    state_   = SubscriberState::kRefused;
  }

  // The slot's ring is unusable: nothing will be delivered again.
  void mark_broken() { state_ = SubscriberState::kBroken; }

  // Announces the options in the own block, then joins as soon as the
  // publisher is there (a subscriber may come up first).
  void start(Delivery delivery, bool wakeups) {
    t_.own->delivery.store(static_cast<std::uint32_t>(delivery), std::memory_order_relaxed);
    t_.own->wakeups.store(wakeups ? 1 : 0, std::memory_order_relaxed);
    t_.own->sleeping.store(0, std::memory_order_relaxed);
    t_.own->leave_epoch.store(0, std::memory_order_relaxed);

    state_ = SubscriberState::kJoining;
    if (meet_publisher())
      join();
  }

  // Re-reads the lifecycle words. `delivered_waiting()` tells whether
  // something delivered to this incarnation still waits to be taken.
  template <class Waiting> SubscriberState refresh(Waiting &&delivered_waiting) {
    switch (state_) {
    case SubscriberState::kJoining:
    case SubscriberState::kServing:
      break;
    default:
      return state_; // final
    }

    if (!publisher_met_ && !meet_publisher())
      return state_; // no publisher yet, or refused
    join();
    if (epoch_ == 0)
      return state_;

    // One load while all is well; the publisher closes every slot's status
    // word when it stops, after its header.
    const std::uint64_t status = t_.block->slots[t_.slot].status.load(std::memory_order_acquire);
    if (status == slot_status(epoch_, SlotPhase::kServing))
      return state_ = SubscriberState::kServing;

    const auto &h              = t_.block->header;
    const bool  same_publisher = h.incarnation.load(std::memory_order_relaxed) == incarnation_;

    // A publisher that stopped while serving us took nothing back: hand out
    // what it delivered before reporting it gone. Its last publish happened
    // before the status store we just acquired, so delivered_waiting() sees it.
    if (status == slot_status(epoch_, SlotPhase::kStopped) && same_publisher &&
        delivered_waiting())
      return state_ = SubscriberState::kServing; // perhaps admitted and stopped since we last looked

    if (h.state.load(std::memory_order_relaxed) != static_cast<std::uint32_t>(BlockState::kReady) ||
        !same_publisher)
      return state_ = SubscriberState::kPublisherGone;
    if (status == slot_status(epoch_, SlotPhase::kOpen))
      return state_; // not admitted yet
    return state_ = SubscriberState::kRevoked;
  }

  // The publisher's process has ended. If it could not say so in its block, because it
  // was killed, that is decided here, once nothing waits to be taken any more.
  template <class Waiting> void publisher_ended(Waiting &&delivered_waiting) {
    refresh(delivered_waiting);
    if ((state_ == SubscriberState::kServing || state_ == SubscriberState::kJoining) &&
        !delivered_waiting())
      state_ = SubscriberState::kPublisherGone;
  }

  void announce_leave() {
    if (state_ == SubscriberState::kLeft || state_ == SubscriberState::kRefused)
      return;

    if (epoch_ != 0)
      t_.own->leave_epoch.store(epoch_, std::memory_order_release);
    state_ = SubscriberState::kLeft;
  }

private:
  // Checks the publisher once it has initialised its block.
  // False while there is no publisher, or when refused.
  bool meet_publisher() {
    const auto &h = t_.block->header;
    if (h.state.load(std::memory_order_acquire) != static_cast<std::uint32_t>(BlockState::kReady))
      return false;

    if (t_.type_id != 0 && load_once(h.type_id) != t_.type_id) {
      refuse(Refusal::kTypeMismatch);
      return false;
    }

    incarnation_                  = h.incarnation.load(std::memory_order_relaxed);
    const std::uint32_t integrity = load_once(h.integrity);
    publisher_integrity_          = static_cast<Integrity>(
        std::min<std::uint32_t>(integrity, static_cast<std::uint32_t>(Integrity::kD)));

    zero_copy_     = publisher_integrity_ >= t_.zero_copy_integrity;
    publisher_met_ = true;
    return true;
  }

  void join() {
    if (epoch_ != 0)
      return;

    std::uint32_t e = t_.epoch;
    if (e == 0 && t_.epoch_source != nullptr)
      e = t_.epoch_source->load(std::memory_order_acquire);

    if (e == 0)
      return;
    epoch_ = e;
    t_.own->join_epoch.store(e, std::memory_order_release);
  }

  Terms           t_;
  SubscriberState state_               = SubscriberState::kRefused;
  Refusal         refusal_             = Refusal::kNone;
  Integrity       publisher_integrity_ = Integrity::kQM;
  bool            zero_copy_           = true; // cleared only by the integrity gate
  bool            publisher_met_       = false;
  std::uint32_t   incarnation_         = 0;
  std::uint32_t   epoch_               = 0;
};

} // namespace zc::direct
