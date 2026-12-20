// The sleep and wake halves of Subscriber::wait_for(), side by side, because
// their correctness is one argument:
//
//   subscriber (sleep)                    publisher (wake)
//   ------------------                    ----------------
//   seen = wake word                      post the sample
//   sleeping = 1                          fence(seq_cst)
//   fence(seq_cst)                        if sleeping: bump the wake word,
//   if nothing waits: futex_wait(seen)       futex_wake_all
//
// Either the publisher sees `sleeping` and wakes the subscriber, or the
// subscriber sees the sample and does not sleep. A wake between `seen` and
// the wait changes the word, so the wait returns at once.
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

#include "zc/core/types.hpp"
#include "zc/direct/memory/layout.hpp"
#include "zc/direct/posix/futex.hpp"

namespace zc::direct {

template <class Cfg> class WakeProtocol {
  using L = Layout<Cfg>;

public:
  // Subscriber side. Sleeps for at most `timeout`, unless `still_empty()`
  // says, after `sleeping` is announced, that there is something to take.
  template <class StillEmpty>
  static void sleep(const typename L::PublisherBlock &block, typename L::SubscriberBlock &own,
                    unsigned slot, std::chrono::nanoseconds timeout, StillEmpty &&still_empty) {
    auto               &word = block.channel[slot].wake;
    const std::uint32_t seen = word.load(std::memory_order_acquire);

    own.sleeping.store(1, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_seq_cst); // pairs with wake()
    if (still_empty())
      detail::futex_wait(word, seen, timeout);
    own.sleeping.store(0, std::memory_order_relaxed);
  }

  // Publisher side. Wakes those of `delivered` that announced they may
  // sleep (`wakeups` is the mask of subscribers that allow it); `sleeping(c)`
  // tells whether slot c is about to sleep.
  template <class Sleeping>
  static void wake(typename L::PublisherBlock &block, Mask delivered, Mask wakeups,
                   Sleeping &&sleeping) {
    const Mask m = delivered & wakeups;
    if (m == 0)
      return;

    std::atomic_thread_fence(std::memory_order_seq_cst); // pairs with sleep()

    for (Mask x = m; x != 0; x &= x - 1) {
      const unsigned c = static_cast<unsigned>(__builtin_ctz(x));
      if (!sleeping(c))
        continue;

      auto &word = block.channel[c].wake;
      word.store(word.load(std::memory_order_relaxed) + 1, std::memory_order_release);
      detail::futex_wake_all(word);
    }
  }
};

} // namespace zc::direct
