// The hardware floor of request/response: one cache line handed back and forth
// between two pinned threads, with no protocol around it.
//
//   bench_floor [--cpu-a 0] [--cpu-b 1] [--iters 10000000]
//
// It reports the metric of bench_ipc --pingpong and of iceoryx2's
// benchmark-publish-subscribe, elapsed / (2 * round trips). Their result
// divided by this one is what the protocol costs on top of the hardware, which
// unlike nanoseconds can be compared between machines.
#include <pthread.h>
#include <sched.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>

namespace {

// 128 bytes apart: the adjacent-line prefetcher moves lines in pairs.
struct alignas(128) Line {
  std::atomic<std::uint64_t> v{0};
};

bool pin(int cpu) {
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  return pthread_setaffinity_np(pthread_self(), sizeof set, &set) == 0;
}

} // namespace

int main(int argc, char **argv) {
  int           cpu_a = 0;
  int           cpu_b = 1;
  std::uint64_t iters = 10000000;
  for (int i = 1; i < argc; ++i) {
    const std::string a   = argv[i];
    auto              val = [&]() -> const char              *{ return i + 1 < argc ? argv[++i] : "0"; };
    if (a == "--cpu-a")
      cpu_a = std::atoi(val());
    else if (a == "--cpu-b")
      cpu_b = std::atoi(val());
    else if (a == "--iters")
      iters = static_cast<std::uint64_t>(std::atoll(val()));
  }
  if (iters == 0 || !pin(cpu_a)) {
    std::fprintf(stderr, "bench_floor: bad --iters or --cpu-a\n");
    return 1;
  }
  // Allocated after pinning, so that the first touch places them on this node.
  const auto          lines  = std::make_unique<Line[]>(2);
  Line               &ping   = lines[0];
  Line               &pong   = lines[1];
  const std::uint64_t warmup = iters / 5;
  const std::uint64_t total  = warmup + iters;

  std::atomic<bool> pinned{true};
  std::thread       b([&] {
    pinned.store(pin(cpu_b), std::memory_order_relaxed);
    for (std::uint64_t i = 1; i <= total; ++i) {
      while (ping.v.load(std::memory_order_acquire) != i) {
      }
      pong.v.store(i, std::memory_order_release);
    }
  });
  auto              run = [&](std::uint64_t from, std::uint64_t to) {
    for (std::uint64_t i = from; i <= to; ++i) {
      ping.v.store(i, std::memory_order_release);
      while (pong.v.load(std::memory_order_acquire) != i) {
      }
    }
  };
  run(1, warmup);
  const auto t0 = std::chrono::steady_clock::now();
  run(warmup + 1, total);
  const double ns =
      std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - t0).count();
  b.join();
  if (!pinned.load(std::memory_order_relaxed)) {
    std::fprintf(stderr, "bench_floor: bad --cpu-b\n");
    return 1;
  }
  std::printf("bench=floor cpu_a=%d cpu_b=%d iters=%llu half_rtt_mean_ns=%.1f\n", cpu_a, cpu_b,
              static_cast<unsigned long long>(iters), ns / (2.0 * static_cast<double>(iters)));
  return 0;
}
