// The publisher's half of one channel's split ring (virtio wire format): writes desc[] and avail, only reads
// used. The subscriber's half is RxRing (communication/rx_ring.hpp).
//
// It keeps its bookkeeping in private memory and checks everything the subscriber wrote before acting on it, so
// a faulty subscriber can only stop its own channel. It never writes the subscriber's memory, which is what
// allows the used ring to live in an object mapped read-only by the publisher.
#pragma once

#include <cstdint>

#include "zc/core/split_ring_layout.hpp"
#include "zc/core/types.hpp"
#include "zc/direct/memory/checked_load.hpp"

namespace zc::direct {

template <std::uint16_t N> class TxRing {
  static_assert(is_pow2(N) && N <= 0x8000);

public:
  struct Returned {
    std::uint16_t id     = 0;
    std::uint32_t len    = 0; // as written by the subscriber, not trusted
    std::uint32_t cookie = 0; // the publisher's own value from prepare()
  };

  enum class Reap : std::uint8_t { kOk, kEmpty, kCorrupt };

  // Starts a fresh incarnation in the publisher's own memory. The used ring is
  // the subscriber's: it zeroes it before it joins.
  void reset(virtio::Desc *desc, virtio::Avail<N> *avail) noexcept {
    desc_  = desc;
    avail_ = avail;
    used_  = nullptr;

    for (std::uint16_t i = 0; i < N; ++i) {
      desc_[i]        = virtio::Desc{};
      avail_->ring[i] = 0;
      free_[i]        = static_cast<std::uint16_t>(N - 1 - i);
      state_[i]       = State::kFree;
      cookie_[i]      = 0;
    }

    avail_->flags.store(0, std::memory_order_relaxed);
    avail_->idx.store(0, std::memory_order_release);

    free_count_ = N;
    avail_idx_  = 0;
    last_used_  = 0;
  }

  void attach(const virtio::Used<N> *used) noexcept {
    used_      = used;
    last_used_ = 0;
  }

  void detach() noexcept { used_ = nullptr; }

  // Writes a descriptor without showing it to the subscriber. kNone when all N
  // descriptors are in flight. `tag` travels to the subscriber; `cookie` stays here.
  std::uint16_t prepare(std::uint64_t addr, std::uint32_t len, std::uint32_t cookie,
                        std::uint16_t tag = 0) noexcept {
    if (free_count_ == 0)
      return kNone;

    const std::uint16_t id = free_[--free_count_];
    desc_[id]              = virtio::Desc{addr, len, virtio::kDescRead, tag};
    cookie_[id]            = cookie;
    state_[id]             = State::kPrepared;

    return id;
  }

  // Shows a prepared descriptor through avail (queue delivery).
  void expose(std::uint16_t id) noexcept {
    state_[id]                         = State::kExposed;
    avail_->ring[avail_idx_ & (N - 1)] = id;
    ++avail_idx_;
    avail_->idx.store(avail_idx_, std::memory_order_release);
  }

  // Takes back a prepared descriptor the subscriber never received. Returns
  // its cookie.
  std::uint32_t revoke(std::uint16_t id) noexcept {
    free_[free_count_++] = id;
    state_[id]           = State::kFree;
    return cookie_[id];
  }

  // Takes back every descriptor the subscriber gave back since the last call
  // and hands each to `returned(const Returned &)`. kCorrupt when the used ring
  // claims more than was ever handed out, or names a descriptor that is not
  // out; the entries before the bad one have been taken back. Needs attach().
  template <class F> Reap reap(F &&returned) noexcept {
    const std::uint16_t widx = used_->idx.load(std::memory_order_acquire);
    const auto          n    = static_cast<std::uint16_t>(widx - last_used_);

    if (n == 0)
      return Reap::kEmpty;
    if (n > in_flight())
      return Reap::kCorrupt;

    for (std::uint16_t i = 0; i < n; ++i) {
      const virtio::UsedElem e = load_once(used_->ring[last_used_ & (N - 1)]);
      if (e.id >= N || state_[e.id] == State::kFree)
        return Reap::kCorrupt;

      state_[e.id]         = State::kFree;
      free_[free_count_++] = e.id;
      ++last_used_;
      returned(Returned{e.id, e.len, cookie_[e.id]});
    }

    return Reap::kOk;
  }

  std::uint16_t in_flight() const noexcept { return static_cast<std::uint16_t>(N - free_count_); }

private:
  enum class State : std::uint8_t { kFree, kPrepared, kExposed };

  virtio::Desc          *desc_  = nullptr;
  virtio::Avail<N>      *avail_ = nullptr;
  const virtio::Used<N> *used_  = nullptr;

  std::uint16_t free_[N]   = {};
  State         state_[N]  = {};
  std::uint32_t cookie_[N] = {};

  std::uint16_t free_count_ = 0;
  std::uint16_t avail_idx_  = 0;
  std::uint16_t last_used_  = 0;
};

} // namespace zc::direct
