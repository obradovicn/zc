// IndexRing with remove() and contains(): a FIFO of 16-bit indices, oldest in
// front, that gives up any index in O(1), wherever it is. Nothing in the
// library uses it yet.
//
// It holds the indices 0 .. kIds - 1, each at most once. So the place of an
// index can be kept under its own number: next_[i] and prev_[i] are its
// neighbours. The links close into a ring through one extra place, kEnd, whose
// next is the front and whose prev is the back:
//
//   kEnd -> 4 -> 0 -> 7 -> kEnd      remove(0):  kEnd -> 4 -> 7 -> kEnd
//
// There is no array of the entries in order beside the links: a removal would
// leave a hole in it, and while one old index stays in front, the holes behind
// it would use the array up.
#pragma once

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>

#include "zc/core/types.hpp"

namespace zc {

template <std::size_t kIds, std::size_t Cap = kIds> class IndexRingV2 {
  static_assert(Cap > 0 && kIds > 0 && kIds < kNone);

public:
  IndexRingV2() { clear(); }

  bool                         empty() const { return count_ == 0; }
  bool                         full() const { return count_ >= Cap; }
  std::size_t                  size() const { return count_; }
  static constexpr std::size_t capacity() { return Cap; }

  bool contains(std::uint16_t v) const { return v < kIds && next_[v] != kNone; }

  // False when the ring is full, or `v` is in it already or out of range.
  bool push_back(std::uint16_t v) {
    if (full() || v >= kIds || next_[v] != kNone)
      return false;

    const std::uint16_t last = prev_[kEnd];
    next_[last]              = v;
    prev_[v]                 = last;
    next_[v]                 = kEnd;
    prev_[kEnd]              = v;
    ++count_;
    return true;
  }

  bool pop_front(std::uint16_t &out) {
    if (empty())
      return false;
    out = next_[kEnd];
    return remove(out);
  }

  // Takes `v` out; the others keep their order. False when it is not in the ring.
  bool remove(std::uint16_t v) {
    if (!contains(v))
      return false;

    next_[prev_[v]] = next_[v];
    prev_[next_[v]] = prev_[v];
    next_[v]        = kNone;
    --count_;
    return true;
  }

  std::uint16_t front() const {
    assert(!empty());
    return next_[kEnd];
  }

  std::uint16_t back() const {
    assert(!empty());
    return prev_[kEnd];
  }

  // The index that came in after `v`, which is in the ring; kNone after the last.
  std::uint16_t after(std::uint16_t v) const {
    assert(contains(v));
    return next_[v] == kEnd ? kNone : next_[v];
  }

  void clear() {
    next_.fill(kNone);
    next_[kEnd] = prev_[kEnd] = kEnd;
    count_                    = 0;
  }

private:
  static constexpr std::uint16_t kEnd = static_cast<std::uint16_t>(kIds);

  std::array<std::uint16_t, kIds + 1> next_{}; // kNone: not in the ring
  std::array<std::uint16_t, kIds + 1> prev_{};
  std::size_t                         count_ = 0;
};

} // namespace zc
