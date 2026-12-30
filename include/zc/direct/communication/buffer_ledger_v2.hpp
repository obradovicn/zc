// An alternative to BufferLedger (buffer_ledger.hpp) in which the state of a
// buffer is the ring its number is in. Nothing in the library uses it yet.
//
//            lend()              publish()
//   free ------------> pending ------------> loaned
//    ^                    |                     |
//    +---- cancel() ------+                     |
//    +---- drop_holder(), drop_slot(): the last reader let go, and not kept
//
//   free     waits to be lent; the front has been free the longest
//   pending  the application writes it   (BufferLedger calls this loaned)
//   loaned   subscribers read it         (BufferLedger calls this held)
//
// Every ring is in order of age, oldest in front. Buffers leave `free` in that
// order, but not the other two: the application may publish its loans in any
// order, and subscribers return buffers in any order. IndexRingV2 gives up a
// number in O(1) wherever it is, and knows whether it has it.
//
// The publisher may also keep the last buffers it published, for subscribers
// that join later: a fourth ring, `kept`. Those buffers stay loaned, read or
// not, until newer ones push them out.
//
// A ring says which buffers are loaned, not to whom, so the readers of each
// buffer are still a mask: it tells when the last one lets go, and what a
// crashed one held.
//
// Unlike BufferLedger there are no generations: the number of an old loan is
// accepted again once its buffer is back in `pending`. Loan rules that out.
//
// Threading: one thread, the publisher's.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "zc/core/index_ring_v2.hpp"
#include "zc/core/types.hpp"

namespace zc::direct {

template <std::size_t kPool, unsigned kWorking> class BufferLedgerV2 {
public:
  // Puts every buffer on the free ring. Call once, before the first lend().
  void fill() {
    for (std::size_t b = 0; b < kPool; ++b)
      free_.push_back(static_cast<std::uint16_t>(b));
  }

  // ---- pending: the application writes a buffer

  bool working_full() const { return pending_.full(); }

  // Takes the oldest free buffer. False when none is free, or when the
  // application already has kWorking.
  bool lend(std::uint16_t &id) {
    return !pending_.full() && free_.pop_front(id) && pending_.push_back(id);
  }

  bool is_pending(std::uint16_t id) const { return pending_.contains(id); }

  // The buffer goes to `holders`. Nobody: it is free at once. False, and no
  // change, when it is not pending.
  bool publish(std::uint16_t id, Mask holders) {
    if (!pending_.remove(id))
      return false;

    holders_[id] = holders;
    return holders != 0 ? loaned_.push_back(id) : free_.push_back(id);
  }

  // As publish(), but keeps the buffer, read or not, until `last` newer ones are
  // kept. `last` is the length of the history; 0 is publish().
  bool publish_and_keep(std::uint16_t id, Mask holders, std::size_t last) {
    if (last == 0)
      return publish(id, holders);
    if (!pending_.remove(id))
      return false;

    holders_[id] = holders;
    loaned_.push_back(id);
    kept_.push_back(id);
    if (std::uint16_t oldest = kNone; kept_.size() > last && kept_.pop_front(oldest))
      free_if_unused(oldest);
    return true;
  }

  // The buffer is free again, unpublished. False when it is not pending.
  bool cancel(std::uint16_t id) { return pending_.remove(id) && free_.push_back(id); }

  // ---- loaned: subscribers read a buffer

  // `slot` reads the buffer too. False, and no change, when it is not loaned.
  bool add_holder(std::uint16_t id, unsigned slot) {
    if (!loaned_.contains(id))
      return false;
    holders_[id] |= bit(slot);
    return true;
  }

  // `slot` returned the buffer. No change when it does not hold it.
  void drop_holder(std::uint16_t id, unsigned slot) {
    if ((holders_[id] & bit(slot)) == 0)
      return;

    holders_[id] &= ~bit(slot);
    free_if_unused(id);
  }

  // Takes back every buffer `slot` still holds, oldest first.
  void drop_slot(unsigned slot) {
    for (std::uint16_t b = oldest_loaned(); b != kNone;) {
      const std::uint16_t next = loaned_.after(b);
      drop_holder(b, slot);
      b = next;
    }
  }

  // The buffer that has been out the longest; kNone when none is. With a
  // history it may be one that is only kept: then nobody holds it.
  std::uint16_t oldest_loaned() const { return loaned_.empty() ? kNone : loaned_.front(); }

  // ---- kept: the history, oldest first. kNone at its end.

  std::uint16_t oldest_kept() const { return kept_.empty() ? kNone : kept_.front(); }
  std::uint16_t newest_kept() const { return kept_.empty() ? kNone : kept_.back(); }
  std::uint16_t kept_after(std::uint16_t id) const { return kept_.after(id); }

  // ---- numbers

  std::size_t free_count() const { return free_.size(); }
  std::size_t pending_count() const { return pending_.size(); }
  std::size_t loaned_count() const { return loaned_.size(); }
  std::size_t kept_count() const { return kept_.size(); } // of the loaned ones

  // Buffer conservation: every buffer is free, pending or loaned, and it is
  // loaned exactly when somebody reads it or it is kept. Adds, per slot, how many buffers it holds to `per_slot`.
  template <std::size_t N> bool audit(std::array<unsigned, N> &per_slot) const {
    for (std::size_t b = 0; b < kPool; ++b) {
      const auto id    = static_cast<std::uint16_t>(b);
      const bool read  = loaned_.contains(id); // or kept
      const int  rings = int{free_.contains(id)} + int{pending_.contains(id)} + int{read};
      if (rings != 1 || read != (holders_[b] != 0 || kept_.contains(id)))
        return false;

      for (unsigned c = 0; c < N; ++c)
        per_slot[c] += (holders_[b] & bit(c)) != 0;
    }

    return free_.size() + pending_.size() + loaned_.size() == kPool;
  }

private:
  void free_if_unused(std::uint16_t id) {
    if (holders_[id] != 0 || kept_.contains(id))
      return;
    loaned_.remove(id);
    free_.push_back(id);
  }

  IndexRingV2<kPool>           free_;
  IndexRingV2<kPool, kWorking> pending_;
  IndexRingV2<kPool>           loaned_;
  IndexRingV2<kPool>           kept_; // these are in loaned_ too

  std::array<Mask, kPool> holders_{}; // who reads each buffer
};

} // namespace zc::direct
