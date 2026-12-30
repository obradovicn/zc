// A cheap clock for things that happen about every so often: the time of the last timer tick (1 to 10 ms
// old), read without asking the hardware. It costs a few nanoseconds also where steady_clock is slow.
#pragma once

#include <chrono>

#if defined(__linux__)
#include <time.h>
#endif

namespace zc::direct::detail {

// Comparable with steady_clock::now(), and never ahead of it.
inline std::chrono::steady_clock::time_point coarse_now() {
#if defined(__linux__)
  timespec ts{};
  ::clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
  return std::chrono::steady_clock::time_point(std::chrono::seconds(ts.tv_sec) +
                                               std::chrono::nanoseconds(ts.tv_nsec));
#else
  return std::chrono::steady_clock::now();
#endif
}

} // namespace zc::direct::detail
