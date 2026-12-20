// Waking a subscriber that sleeps until samples arrive.
//
// The publisher bumps a 32-bit word in its own block and wakes waiters with a
// futex. It never takes a lock a subscriber could hold, and it only makes the
// syscall when the subscriber announced that it is about to sleep: a polling
// subscriber costs the publisher nothing. The futex is process-shared and only
// read by the waiter, so it works on a read-only mapping.
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

#if defined(__linux__)
#include <climits>
#include <ctime>
#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace zc::direct::detail {

// Sleeps while `word` still equals `seen`, at most `timeout`. Spurious returns
// are allowed: callers re-check their condition.
inline void futex_wait(const std::atomic<std::uint32_t> &word, std::uint32_t seen,
                       std::chrono::nanoseconds timeout) {
#if defined(__linux__)
  const auto ns = timeout.count() < 0 ? 0 : timeout.count();
  timespec   ts{static_cast<time_t>(ns / 1000000000), static_cast<long>(ns % 1000000000)};

  ::syscall(SYS_futex, const_cast<std::atomic<std::uint32_t> *>(&word), FUTEX_WAIT, seen, &ts,
            nullptr, 0);
#else
  const auto until = std::chrono::steady_clock::now() + timeout;
  while (word.load(std::memory_order_acquire) == seen && std::chrono::steady_clock::now() < until)
    std::this_thread::yield();
#endif
}

inline void futex_wake_all(std::atomic<std::uint32_t> &word) {
#if defined(__linux__)
  ::syscall(SYS_futex, &word, FUTEX_WAKE, INT_MAX, nullptr, nullptr, 0);
#else
  (void)word;
#endif
}

} // namespace zc::direct::detail
