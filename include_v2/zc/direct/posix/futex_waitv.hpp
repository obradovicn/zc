// Sleeping on several futex words at once (Linux 5.16 and later: futex_waitv).
//
// Woken by futex_wake_all() on any of the words, see posix/futex.hpp. Like
// futex_wait() it only reads the words, so read-only mappings will do.
// Where the system call is missing or forbidden it naps instead, 1 ms at most.
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

#if defined(__linux__)
#include <cerrno>
#include <ctime>
#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

// ZC_NO_FUTEX_WAITV leaves the system call out, to test what happens without it.
#if defined(__linux__) && defined(SYS_futex_waitv) && !defined(ZC_NO_FUTEX_WAITV)
#define ZC_HAS_FUTEX_WAITV 1
#else
#define ZC_HAS_FUTEX_WAITV 0
#endif

namespace zc::direct::detail {

struct WaitWord {
  const std::atomic<std::uint32_t> *word = nullptr;
  std::uint32_t                     seen = 0;
};

// Sleeps while every word still equals its `seen`, until `until` at the latest.
// False when the time ran out. Spurious returns are allowed: callers re-check
// their condition.
template <unsigned kMax>
bool futex_wait_any(const WaitWord (&words)[kMax], unsigned count,
                    std::chrono::steady_clock::time_point until) {
#if ZC_HAS_FUTEX_WAITV
  static_assert(kMax <= FUTEX_WAITV_MAX);
  futex_waitv waiters[kMax];
  for (unsigned i = 0; i < count; ++i) {
    waiters[i]       = {};
    waiters[i].val   = words[i].seen;
    waiters[i].uaddr = reinterpret_cast<std::uintptr_t>(words[i].word);
    waiters[i].flags = FUTEX_32; // not private: the publisher may be another process
  }

  // steady_clock is CLOCK_MONOTONIC here, and the time is an absolute one.
  const auto ns = std::chrono::nanoseconds(until.time_since_epoch()).count();
  timespec   ts{static_cast<time_t>(ns / 1000000000), static_cast<long>(ns % 1000000000)};

  if (::syscall(SYS_futex_waitv, waiters, count, 0, &ts, CLOCK_MONOTONIC) >= 0)
    return true;
  if (errno == EAGAIN || errno == EINTR) // a word had changed already, or a signal
    return true;
  if (errno == ETIMEDOUT)
    return false;
#else
  (void)words;
  (void)count;
#endif
  const auto now = std::chrono::steady_clock::now();
  if (now >= until)
    return false;
  std::this_thread::sleep_until(
      std::min(until, now + std::chrono::steady_clock::duration(std::chrono::milliseconds(1))));
  return true;
}

} // namespace zc::direct::detail
