// The subscriber's half of one channel's split ring (virtio wire format): writes used, only reads desc[] and
// avail. The publisher's half is TxRing (communication/tx_ring.hpp).
//
// It keeps its bookkeeping in private memory and checks everything the publisher wrote before acting on it, so
// a faulty publisher can only stop this one channel.
#pragma once

#include <bitset>
#include <cstdint>

#include "zc/core/split_ring_layout.hpp"
#include "zc/core/types.hpp"
#include "zc/direct/memory/checked_load.hpp"

namespace zc::direct {

template <std::uint16_t N> class RxRing {
  static_assert(is_pow2(N) && N <= 0x8000);

public:
  struct Taken {
    std::uint16_t id = 0;
    virtio::Desc  desc{}; // a private copy: read exactly once
  };

  // Starts a fresh incarnation; the used ring is ours, so we zero it.
  void reset(const virtio::Desc *desc, const virtio::Avail<N> *avail,
             virtio::Used<N> *used) noexcept {
    desc_  = desc;
    avail_ = avail;
    used_  = used;

    used_->flags.store(0, std::memory_order_relaxed);
    for (std::uint16_t i = 0; i < N; ++i)
      used_->ring[i] = virtio::UsedElem{};
    used_->idx.store(0, std::memory_order_release);

    held_.reset();
    in_flight_  = 0;
    last_avail_ = 0;
    used_idx_   = 0;
    broken_     = false;
    refused_    = 0;
  }

  bool has_posted() const noexcept {
    return !broken_ && avail_->idx.load(std::memory_order_acquire) != last_avail_;
  }

  // Next descriptor posted through avail. False when there is none, or when
  // the publisher posted something impossible (the ring then stays broken).
  bool take(Taken &out) noexcept {
    if (broken_)
      return false;

    const std::uint16_t widx    = avail_->idx.load(std::memory_order_acquire);
    const auto          pending = static_cast<std::uint16_t>(widx - last_avail_);

    if (pending == 0)
      return false;
    if (pending > N - in_flight_) // more than the publisher can have out
      return fail();

    const std::uint16_t id = load_once(avail_->ring[last_avail_ & (N - 1)]);
    ++last_avail_;
    return accept(id, out);
  }

  // A descriptor handed over outside avail (latest delivery's mailbox).
  bool adopt(std::uint16_t id, Taken &out) noexcept { return !broken_ && accept(id, out); }

  // Returns a descriptor this side holds. Ids it does not hold are refused and
  // counted, so a double release never reaches the publisher.
  bool give_back(std::uint16_t id, std::uint32_t len) noexcept {
    if (id >= N || !held_[id]) {
      ++refused_;
      return false;
    }

    held_[id] = false;
    --in_flight_;

    used_->ring[used_idx_ & (N - 1)] = virtio::UsedElem{id, 0, len};
    ++used_idx_;
    used_->idx.store(used_idx_, std::memory_order_release);

    return true;
  }

  bool          broken() const noexcept { return broken_; }
  std::uint32_t refused() const noexcept { return refused_; }
  std::uint16_t in_flight() const noexcept { return in_flight_; }

private:
  bool accept(std::uint16_t id, Taken &out) noexcept {
    if (id >= N || held_[id]) // out of range, or handed out twice
      return fail();

    held_[id] = true;
    ++in_flight_;

    out.id   = id;
    out.desc = load_once(desc_[id]);
    return true;
  }

  bool fail() noexcept {
    broken_ = true;
    return false;
  }

  const virtio::Desc     *desc_  = nullptr;
  const virtio::Avail<N> *avail_ = nullptr;
  virtio::Used<N>        *used_  = nullptr;

  std::bitset<N> held_;

  std::uint16_t in_flight_  = 0;
  std::uint16_t last_avail_ = 0;
  std::uint16_t used_idx_   = 0;
  bool          broken_     = false;
  std::uint32_t refused_    = 0;
};

} // namespace zc::direct
