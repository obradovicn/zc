// One publisher and 1 to 3 subscribers, each a thread on its own core: what a
// sample costs the publisher when nothing is lost.
//
//   bench_threads [--cpus 0,1,2,3] [--samples 500000] [--clock never|wait|sample]
//
// The clock is read twice per run, never per sample: where Linux has to use
// the hpet clock, one read takes longer than ten samples. To see what reading it
// would cost, --clock wait reads it four times whenever the publisher has to wait,
// the most iceoryx2 v0.10.1 does for one wait, and --clock sample reads it once per
// sample, which iceoryx2 never does. The publisher waits while a subscriber holds
// its whole grant, so every sample reaches everybody.
// analysis/iceoryx2/iceoryx2_threads.rs is the same loop for iceoryx2.
//
// tests/ledger_v2 builds it once per ledger; ZC_LEDGER_NAME says which.
// Prints one line of key=value pairs per number of subscribers.
#include <pthread.h>
#include <sched.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "zc/direct/direct.hpp"

#ifndef ZC_LEDGER_NAME
#define ZC_LEDGER_NAME "v1"
#endif

namespace {

namespace zd = zc::direct;

constexpr unsigned kDepth = 32; // samples a subscriber may hold

template <unsigned kSubs> struct Cfg {
  static constexpr unsigned      kSubscribers = kSubs;
  static constexpr unsigned      kGrant       = kDepth;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = kDepth;
  static constexpr std::size_t   kBufferSize  = 4096;
};

enum class Clock { kNever, kWait, kSample };

inline void read_clock() {
  asm volatile("" : : "r"(std::chrono::steady_clock::now().time_since_epoch().count()));
}

[[noreturn]] void fail(const char *what) {
  std::fprintf(stderr, "bench_threads: %s\n", what);
  std::exit(1);
}

void pin(int cpu) {
  cpu_set_t cs;
  CPU_ZERO(&cs);
  CPU_SET(cpu, &cs);
  if (::pthread_setaffinity_np(::pthread_self(), sizeof cs, &cs) != 0)
    fail("bad --cpus");
}

template <unsigned kSubs>
void run(const std::vector<int> &cpus, std::uint64_t samples, Clock clock) {
  zd::LocalDomain<Cfg<kSubs>> domain("/bench/threads");
  auto                        pub = domain.publisher();
  std::atomic<bool>           stop{false};
  std::atomic<std::uint64_t>  taken{0}, sum{0};

  std::vector<std::thread> threads;
  for (unsigned c = 0; c < kSubs; ++c)
    threads.emplace_back([&, c] {
      pin(cpus[c + 1]);
      auto          sub = domain.subscribe(c, {zd::Delivery::kQueue});
      std::uint64_t n = 0, total = 0;
      for (;;) {
        const bool stopping = stop.load(std::memory_order_acquire);
        if (auto s = sub.take()) {
          std::uint64_t v = 0;
          std::memcpy(&v, s->data(), sizeof v);
          total += v;
          ++n;
        } else if (stopping) {
          break;
        }
      }
      taken += n;
      sum += total;
    });

  pin(cpus[0]);
  while (__builtin_popcount(pub.serving()) != static_cast<int>(kSubs))
    pub.collect();

  std::uint64_t next = 0, waits = 0;
  const auto    send = [&](std::uint64_t n) {
    for (std::uint64_t i = 0; i < n; ++i) {
      for (unsigned c = 0; c < kSubs; ++c) {
        if (pub.held(c) >= kDepth)
          pub.collect(); // what it returned already
        if (pub.held(c) < kDepth)
          continue;
        ++waits;
        if (clock == Clock::kWait)
          for (int r = 0; r < 4; ++r)
            read_clock();
        while (pub.held(c) >= kDepth)
          pub.collect();
      }
      if (clock == Clock::kSample)
        read_clock();
      auto loan = pub.loan();
      ++next;
      std::memcpy(loan.data(), &next, sizeof next);
      (void)pub.publish(std::move(loan), 64);
    }
  };

  const std::uint64_t warmup = samples / 5;
  send(warmup);
  const auto t0 = std::chrono::steady_clock::now();
  send(samples);
  const std::chrono::duration<double, std::nano> ns = std::chrono::steady_clock::now() - t0;

  stop.store(true, std::memory_order_release);
  for (auto &t : threads)
    t.join();
  if (taken != next * kSubs || sum != next * (next + 1) / 2 * kSubs)
    fail("samples were lost");

  std::printf("bench=threads impl=zc ledger=%s subs=%u depth=%u ns_per_sample=%.1f waits=%llu\n",
              ZC_LEDGER_NAME, kSubs, kDepth, ns.count() / static_cast<double>(samples),
              static_cast<unsigned long long>(waits));
}

} // namespace

int main(int argc, char **argv) {
  std::vector<int> cpus{0, 1, 2, 3};
  std::uint64_t    samples = 500000;
  Clock            clock   = Clock::kNever;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a == "--samples" && i + 1 < argc)
      samples = std::strtoull(argv[++i], nullptr, 10);
    else if (a == "--clock" && i + 1 < argc) {
      const std::string c = argv[++i];
      clock = c == "wait" ? Clock::kWait : c == "sample" ? Clock::kSample : Clock::kNever;
    } else if (a == "--cpus" && i + 1 < argc) {
      cpus.clear();
      for (char *p = std::strtok(argv[++i], ","); p != nullptr; p = std::strtok(nullptr, ","))
        cpus.push_back(std::atoi(p));
    } else
      fail("usage: bench_threads [--cpus 0,1,2,3] [--samples 500000] [--clock never|wait|sample]");
  }
  if (cpus.size() != 4 || samples == 0)
    fail("needs four --cpus and at least one sample");

  run<1>(cpus, samples, clock);
  run<2>(cpus, samples, clock);
  run<3>(cpus, samples, clock);
  return 0;
}
