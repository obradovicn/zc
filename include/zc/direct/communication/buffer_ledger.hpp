// Who has each buffer of a publisher's pool. Every buffer is in exactly one
// state: free (waiting in the free list), loaned (the application writes it),
// or held (at least one subscriber may read it). The ledger lives in the
// publisher's own process memory, where no subscriber can reach it.
//
// The ledger knows nothing of channels or rings: it is told who holds what.
// Threading: one thread, the publisher's.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "zc/core/index_ring.hpp"
#include "zc/core/types.hpp"

namespace zc::direct {

template <std::size_t kPool, unsigned kWorking> class BufferLedger {
public:
  // Puts every buffer on the free list. Call once, before the first lend().
  void fill() {
    for (std::size_t b = 0; b < kPool; ++b)
      push_free(static_cast<std::uint16_t>(b));
  }

  // ---- loans: the application writes a buffer

  bool working_full() const { return loans_out_ >= kWorking; }

  // Takes the oldest free buffer. False when none is free.
  bool lend(std::uint16_t &id, std::uint32_t &generation) {
    if (!free_.pop_front(id))
      return false;

    in_free_[id] = false;
    loaned_[id]  = true;
    ++loans_out_;

    generation = ++generation_[id];
    return true;
  }

  // True while `id` is on loan under this very generation: a Loan that was
  // already consumed, or came from elsewhere, does not match.
  bool is_lent(std::uint16_t id, std::uint32_t generation) const {
    return loaned_[id] && generation_[id] == generation;
  }

  // The loan was published: the buffer leaves the loans, hold() follows.
  void unloan(std::uint16_t id) {
    loaned_[id] = false;
    --loans_out_;
  }

  // The loan was cancelled: the buffer is free again.
  void return_loan(std::uint16_t id, std::uint32_t generation) {
    if (!is_lent(id, generation))
      return; // cannot happen through Loan: it is the only way in
    unloan(id);
    push_free(id);
  }

  // ---- holders: subscribers may read a buffer

  // Records who got the published buffer. Nobody: it is free at once.
  void hold(std::uint16_t id, Mask holders) {
    holders_[id] = holders;
    if (holders == 0)
      push_free(id);
  }

  void drop_holder(std::uint16_t id, unsigned channel) {
    holders_[id] &= ~bit(channel);
    if (holders_[id] == 0)
      push_free(id);
  }

  // Takes back every buffer `channel` still holds; `held` counts them down
  // and the scan stops when it reaches zero.
  void drop_channel(unsigned channel, unsigned &held) {
    for (std::size_t b = 0; b < kPool && held != 0; ++b) {
      if ((holders_[b] & bit(channel)) != 0) {
        drop_holder(static_cast<std::uint16_t>(b), channel);
        --held;
      }
    }
  }

  // ---- numbers

  std::size_t free_count() const { return free_.size(); }
  unsigned    loans_out() const { return loans_out_; }

  // Buffer conservation: every buffer is exactly one of loaned, free, held,
  // and the counters agree. Adds, per channel, how many buffers it holds to
  // `per_channel`, for the caller to compare with its own count.
  template <std::size_t N> bool audit(std::array<unsigned, N> &per_channel) const {
    std::size_t pinned = 0, loans = 0, free = 0;

    for (std::size_t b = 0; b < kPool; ++b) {
      const int roles = int{loaned_[b]} + int{in_free_[b]} + int{holders_[b] != 0};
      if (roles != 1)
        return false;

      loans += loaned_[b];
      free += in_free_[b];
      pinned += holders_[b] != 0;
      for (unsigned c = 0; c < N; ++c)
        per_channel[c] += (holders_[b] & bit(c)) != 0;
    }

    return loans == loans_out_ && loans_out_ <= kWorking && free == free_.size() &&
           free + pinned + loans == kPool;
  }

private:
  void push_free(std::uint16_t id) {
    in_free_[id] = true;
    free_.push_back(id);
  }

  IndexRing<kPool> free_;

  std::array<bool, kPool>          in_free_{};
  std::array<bool, kPool>          loaned_{};
  std::array<Mask, kPool>          holders_{};
  std::array<std::uint32_t, kPool> generation_{};

  unsigned loans_out_ = 0;
};

} // namespace zc::direct
