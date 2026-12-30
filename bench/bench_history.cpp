// What a history of 3 samples costs: copied, or kept in place by the v2 Publisher.
//
//   bench_history [--cpu 5]
//
//   none  no history
//   copy  every published sample is also copied into memory of the publisher, and copied back into
//         loans for a late subscriber, as zc::idl::Writer does it (include/zc/idl/io.hpp)
//   keep  kKeepLast = 3 (include_v2/): the publisher keeps the buffers themselves
//
// publish: fill a sample, publish it, take and release it; ns per sample.
// join:    a subscriber joins, takes the history and leaves; ns per subscriber.
// One thread. Build with include_v2/ in front of include/, as tests/ledger_v2 does.
#include <pthread.h>
#include <sched.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>

#include "zc/direct/direct.hpp"

namespace {

namespace zd = zc::direct;

constexpr unsigned kLast = 3;

enum class How { kNone, kCopy, kKeep };

template <std::size_t kSize, How kHow> struct Cfg {
  static constexpr unsigned      kSubscribers = 2;
  static constexpr unsigned      kGrant       = 4;
  static constexpr unsigned      kWorking     = kHow == How::kCopy ? 2 : 1; // one to give the copies
  static constexpr unsigned      kKeepLast    = kHow == How::kKeep ? kLast : 0;
  static constexpr unsigned      kPool        = kSubscribers * kGrant + kWorking + kKeepLast;
  static constexpr std::uint16_t kRing        = 4;
  static constexpr std::size_t   kBufferSize  = kSize;
};

[[noreturn]] void fail(const char *what) {
  std::fprintf(stderr, "bench_history: %s\n", what);
  std::exit(1);
}

template <class F> double best_ns(int reps, int n, F &&f) {
  double best = 1e18;
  for (int r = 0; r < reps; ++r) {
    const auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < n; ++i)
      f();
    const std::chrono::duration<double, std::nano> ns = std::chrono::steady_clock::now() - t0;
    best                                              = std::min(best, ns.count() / n);
  }
  return best;
}

template <std::size_t kSize, How kHow> void run(const char *name) {
  using C = Cfg<kSize, kHow>;
  constexpr auto size = static_cast<std::uint32_t>(kSize);

  zd::LocalDomain<C> domain("/bench/history");
  auto               pub = domain.publisher();
  auto               sub = domain.subscribe(0);
  while (sub.refresh() != zd::SubscriberState::kServing)
    pub.collect();

  std::unique_ptr<std::uint8_t[]> copies;
  if (kHow == How::kCopy) {
    copies = std::make_unique<std::uint8_t[]>(kLast * kSize);
  }
  unsigned at    = 0;
  int      value = 0;

  const auto publish = [&] {
    auto loan = pub.loan();
    if (!loan)
      fail("no buffer");
    std::memset(loan.data(), ++value, kSize);
    if (kHow == How::kCopy) {
      std::memcpy(copies.get() + at * kSize, loan.data(), kSize);
      at = (at + 1) % kLast;
    }
    (void)pub.publish(std::move(loan), size);
    if (auto s = sub.take(); !s || s->data()[kSize - 1] != static_cast<std::uint8_t>(value))
      fail("wrong sample");
  };
  const auto join = [&] {
    auto late = domain.subscribe(1);
    while (late.refresh() != zd::SubscriberState::kServing)
      pub.collect();
    if (kHow == How::kCopy)
      for (unsigned i = 0; i < kLast; ++i) {
        auto loan = pub.loan();
        std::memcpy(loan.data(), copies.get() + (at + i) % kLast * kSize, kSize);
        (void)pub.publish(std::move(loan), size, zc::bit(1));
      }
    unsigned got = 0;
    while (late.take())
      ++got;
    if (got != (kHow == How::kNone ? 0 : kLast))
      fail("wrong history");
  };

  const int    n          = kSize > 100000 ? 200 : 20000;
  const double publish_ns = best_ns(9, n, publish);
  const double join_ns    = best_ns(9, 200, join);
  std::printf("bench=history how=%s size=%-7zu publish_ns=%8.0f join_ns=%8.0f pool=%u copies=%u\n",
              name, kSize, publish_ns, join_ns, C::kPool, kHow == How::kCopy ? kLast : 0);
}

template <std::size_t kSize> void compare() {
  run<kSize, How::kNone>("none");
  run<kSize, How::kCopy>("copy");
  run<kSize, How::kKeep>("keep");
}

} // namespace

int main(int argc, char **argv) {
  const int cpu = argc == 3 && std::string(argv[1]) == "--cpu" ? std::atoi(argv[2]) : 5;
  cpu_set_t cs;
  CPU_ZERO(&cs);
  CPU_SET(cpu, &cs);
  if (::pthread_setaffinity_np(::pthread_self(), sizeof cs, &cs) != 0)
    fail("bad --cpu");

  compare<64>();
  compare<4096>();
  compare<65536>();
  compare<1048576>();
  return 0;
}
