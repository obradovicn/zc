// FIFO of 16-bit indices: O(1) push_back / pop_front. Used for lists of free buffers.
#pragma once

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>

#include "zc/core/types.hpp"

namespace zc {

template <std::size_t Cap> class IndexRing {
  static_assert(Cap > 0 && Cap < kNone);

public:
  bool                         empty() const { return count_ == 0; }
  bool                         full() const { return count_ == Cap; }
  std::size_t                  size() const { return count_; }
  static constexpr std::size_t capacity() { return Cap; }

  bool push_back(std::uint16_t v) {
    if (full())
      return false;
    buf_[wrap(head_ + count_)] = v;
    ++count_;
    return true;
  }

  bool pop_front(std::uint16_t &out) {
    if (empty())
      return false;
    out   = buf_[head_];
    head_ = wrap(head_ + 1);
    --count_;
    return true;
  }

  std::uint16_t front() const {
    assert(!empty());
    return buf_[head_];
  }

  void clear() {
    head_  = 0;
    count_ = 0;
  }

private:
  // TODO: optimize with i & (N-1)
  static constexpr std::size_t wrap(std::size_t i) { return i >= Cap ? i - Cap : i; }

  std::array<std::uint16_t, Cap> buf_{};
  // TODO: cache line alignment
  std::size_t head_  = 0;
  std::size_t count_ = 0;
};

} // namespace zc
