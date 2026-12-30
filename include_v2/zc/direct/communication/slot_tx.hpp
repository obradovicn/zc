// The publisher's side of one slot: the ring towards one subscriber, how
// many descriptors it holds, the sample numbers, and the latest-delivery
// offer in the mailbox. It moves samples into the slot and takes the
// returns back, and tells the caller when the subscriber broke the protocol;
// it never ends the incarnation itself (see Membership), and it hands
// buffers back to the BufferLedger it is given.
//
// Threading: the publisher's thread.
//
// This is v2: it takes the place of include/zc/direct/communication/slot_tx.hpp when include_v2/ comes before
// include/ on the include path. The only difference: the limit is the grant of this slot (kGrants, see
// config/traits.hpp). It is counted here, in the publisher's own memory, as before.
#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <utility>

#include "zc/core/types.hpp"
#include "zc/direct/communication/buffer_ledger.hpp"
#include "zc/direct/communication/tx_ring.hpp"
#include "zc/direct/config/traits.hpp"
#include "zc/direct/memory/layout.hpp"
#include "zc/direct/memory/words.hpp"

namespace zc::direct {

struct SlotStats {
  // Current incarnation.
  std::uint64_t offered    = 0; // samples addressed to the subscriber
  std::uint64_t delivered  = 0; // ... posted to it, or offered in its mailbox
  std::uint64_t dropped    = 0; // ... not delivered: it held its whole grant
  std::uint64_t superseded = 0; // ... latest: replaced before it took them
  std::uint64_t returned   = 0; // descriptors it gave back
  // Every incarnation of the slot.
  std::uint32_t incarnations = 0;
  std::uint32_t faults       = 0; // incarnations cut off for breaking the protocol
};

template <class Cfg> class SlotTx {
  using Tr                             = Traits<Cfg>;
  using L                              = Layout<Cfg>;
  static constexpr std::uint16_t kRing = Tr::kRing;

public:
  using Shared          = typename L::Slot;
  using SubscriberBlock = typename L::SubscriberBlock;
  using Mailbox         = typename L::Mailbox;
  using Ledger          = BufferLedger<Tr::kPool, Tr::kWorking>;

  enum class Outcome : std::uint8_t {
    kDelivered, // the subscriber got the sample
    kSkipped,   // it did not: its grant is full
    kFaulted,   // it broke the protocol: the caller ends the incarnation
  };

  // Starts an incarnation: a fresh ring on the slot's shared part, reading
  // the subscriber's used ring, and a mailbox to offer in.
  void bind(unsigned slot, Shared &shared, const SubscriberBlock *sub, Mailbox *mailbox) {
    slot_   = slot;
    shared_ = &shared;

    stats_ = SlotStats{0, 0, 0, 0, 0, stats_.incarnations + 1, stats_.faults};
    // field-wise: a ring can be large
    ring_.reset(shared.desc, &shared.avail);
    ring_.attach(&sub->used);

    mailbox_    = mailbox;
    delivery_   = Delivery::kQueue;
    held_       = 0;
    next_seq_   = 1;
    posted_seq_ = 0;
    offer_      = Offer{};
    mailbox->offer.store(0, std::memory_order_relaxed);

    shared.dropped.store(0, std::memory_order_relaxed);
    shared.superseded.store(0, std::memory_order_relaxed);
  }

  void set_delivery(Delivery d) { delivery_ = d; }

  // Ends the incarnation's traffic: takes back everything the subscriber held
  // and lets go of its ring and mailbox.
  void release(Ledger &ledger) {
    if (mailbox_ != nullptr)
      mailbox_->offer.store(0, std::memory_order_relaxed);
    offer_ = Offer{};

    ledger.drop_slot(slot_, held_);

    held_ = 0;
    ring_.detach();
    mailbox_ = nullptr;
  }

  void record_fault() { ++stats_.faults; }

  // Hands the buffer to the subscriber, if it has grant left.
  Outcome deliver(Ledger &ledger, std::uint16_t id, std::uint32_t size) {
    const std::uint64_t seq = next_seq_++;

    ++stats_.offered;
    if (delivery_ == Delivery::kLatest)
      return offer_latest(ledger, id, size, seq);

    switch (room(ledger)) {
    case Room::kFaulted:
      return Outcome::kFaulted;
    case Room::kFull:
      return Outcome::kSkipped;
    case Room::kAvailable:
      break;
    }

    // held < grant <= kRing, so a descriptor is free.
    const std::uint64_t gap = seq - posted_seq_ - 1;
    const auto          tag = static_cast<std::uint16_t>(std::min<std::uint64_t>(gap, kLongGap));
    const std::uint16_t d   = ring_.prepare(L::offset_of(id), size, id, tag);

    if (tag == kLongGap)
      shared_->seq[d] = seq;
    posted_seq_ = seq;
    ring_.expose(d);

    ++held_;
    ++stats_.delivered;
    return Outcome::kDelivered;
  }

  // Takes back what the subscriber returned. False when it returned garbage.
  bool collect_returns(Ledger &ledger) {
    const auto status = ring_.reap([&](const typename TxRing<kRing>::Returned &r) {
      if (r.id == offer_.desc)
        offer_ = Offer{}; // taken from the mailbox, already back
      --held_;
      ++stats_.returned;
      ledger.drop_holder(static_cast<std::uint16_t>(r.cookie), slot_);
    });

    return status != TxRing<kRing>::Reap::kCorrupt;
  }

  unsigned         held() const { return held_; } // see Publisher::collect()
  unsigned         in_flight() const { return ring_.in_flight(); }
  Delivery         delivery() const { return delivery_; }
  const SlotStats &stats() const { return stats_; }

private:
  struct Offer {
    std::uint16_t desc   = kNone;
    std::uint16_t buffer = kNone;
    std::uint64_t seq    = 0;
  };

  enum class Room : std::uint8_t { kAvailable, kFull, kFaulted };

  // Whether the slot may get one more descriptor; takes returns back first
  // when the grant looks full.
  Room room(Ledger &ledger) {
    if (held_ < Tr::grant(slot_))
      return Room::kAvailable;

    if (!collect_returns(ledger))
      return Room::kFaulted;
    if (held_ < Tr::grant(slot_))
      return Room::kAvailable;

    count(shared_->dropped, ++stats_.dropped);
    return Room::kFull;
  }

  // Latest delivery: replaces what waits in the mailbox by the new sample.
  Outcome offer_latest(Ledger &ledger, std::uint16_t id, std::uint32_t size, std::uint64_t seq) {
    if (!withdraw_offer(ledger))
      return Outcome::kFaulted;

    switch (room(ledger)) {
    case Room::kFaulted:
      return Outcome::kFaulted;
    case Room::kFull:
      return Outcome::kSkipped;
    case Room::kAvailable:
      break;
    }

    const std::uint16_t d = ring_.prepare(L::offset_of(id), size, id);
    offer_                = Offer{d, id, seq};
    mailbox_->offer.store(pack_offer(d, seq), std::memory_order_release);

    ++held_;
    ++stats_.delivered;
    return Outcome::kDelivered;
  }

  // Latest delivery: take the waiting sample out of the mailbox. Whoever
  // exchanges the word first owns its content, so the subscriber either took
  // the sample (it comes back through the used ring) or never will.
  // False when the subscriber wrote something it was never given.
  bool withdraw_offer(Ledger &ledger) {
    if (offer_.desc == kNone)
      return true;

    const Offer         offer = std::exchange(offer_, Offer{});
    const std::uint64_t found = mailbox_->offer.exchange(0, std::memory_order_acq_rel);

    if (found == pack_offer(offer.desc, offer.seq)) {
      ring_.revoke(offer.desc);
      --held_;
      count(shared_->superseded, ++stats_.superseded);
      ledger.drop_holder(offer.buffer, slot_);
    } else if (found != 0) {
      return false;
    }

    return true;
  }

  static void count(std::atomic<std::uint64_t> &shared, std::uint64_t value) {
    shared.store(value, std::memory_order_relaxed);
  }

  unsigned slot_   = 0;
  Shared  *shared_ = nullptr;

  TxRing<kRing> ring_;
  Mailbox      *mailbox_ = nullptr;

  Delivery delivery_ = Delivery::kQueue;
  unsigned held_     = 0; // descriptors out: posted, offered, taken, or returned
                          // but not yet collected

  std::uint64_t next_seq_   = 1;
  std::uint64_t posted_seq_ = 0; // queue delivery: number of the last posted sample
  Offer         offer_;          // latest delivery: what waits in the mailbox
  SlotStats     stats_;
};

} // namespace zc::direct
