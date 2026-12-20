// In-process benchmark of zc::direct: one LocalDomain, threads.
//
//   bench_direct [--secs 1] [--cpu-pub 5] [--cpu-sub 6]
//
//   cost    one thread: loan, publish, take, release; ns per sample
//   stream  a publisher and a subscriber thread, the subscriber spends `work`
//           ns per sample: what rate does the publisher keep, what share
//           reaches the subscriber, and how old is a sample when it is taken?
//           Run for queue and latest delivery, with a fast and a slow
//           subscriber.
// Prints one line of key=value pairs per measurement.
#include <pthread.h>
#include <sched.h>
#include <time.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "zc/direct/direct.hpp"

namespace {

namespace zd = zc::direct;

struct Cfg {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = 32;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 32;
  static constexpr std::size_t   kBufferSize  = 4096;
};
using Domain = zd::LocalDomain<Cfg>;

struct Opts {
  double secs    = 1.0;
  int    cpu_pub = 5, cpu_sub = 6;
} g;

std::uint64_t now_ns() {
  timespec ts{};
  ::clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ull +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

void pin(int cpu) {
  cpu_set_t cs;
  CPU_ZERO(&cs);
  CPU_SET(cpu, &cs);
  ::pthread_setaffinity_np(::pthread_self(), sizeof cs, &cs);
}

void spin_for(std::uint64_t ns) {
  const std::uint64_t until = now_ns() + ns;
  while (now_ns() < until) {
  }
}

const char *name(zd::Delivery d) {
  return d == zd::Delivery::kQueue ? "queue" : "latest";
}

template <class Pub, class Sub> void join(Pub &pub, Sub &sub) {
  while (sub.refresh() != zd::SubscriberState::kServing)
    pub.collect();
}

void cost(zd::Delivery delivery) {
  pin(g.cpu_pub);
  Domain d("/bench/cost");
  auto   pub = d.publisher();
  auto   sub = d.subscribe(0, {delivery});
  join(pub, sub);
  constexpr int kN   = 5000000;
  double        best = 1e9;
  std::uint64_t sink = 0;
  for (int rep = 0; rep < 5; ++rep) {
    const std::uint64_t t0 = now_ns();
    for (int i = 0; i < kN; ++i) {
      (void)pub.publish(pub.loan(), 64);
      if (auto s = sub.take())
        sink += s->size();
    }
    best = std::min(best, static_cast<double>(now_ns() - t0) / kN);
  }
  std::printf("bench=cost delivery=%s ns_per_sample=%.1f%s\n", name(delivery), best,
              sink == 0 ? " error=nothing_taken" : "");
}

void stream(zd::Delivery delivery, std::uint64_t work_ns) {
  Domain                     d("/bench/stream");
  auto                       pub = d.publisher();
  std::atomic<bool>          stop{false};
  std::uint64_t              got = 0;
  std::vector<std::uint32_t> age;
  age.reserve(1 << 20);

  std::thread consumer([&] {
    pin(g.cpu_sub);
    auto sub = d.subscribe(0, {delivery});
    for (;;) {
      const bool stopping = stop.load(std::memory_order_acquire);
      auto       s        = sub.take();
      if (!s) {
        if (stopping)
          break;
        continue;
      }
      std::uint64_t stamp = 0;
      std::memcpy(&stamp, s->data(), sizeof stamp);
      if (age.size() < age.capacity())
        age.push_back(static_cast<std::uint32_t>(std::min<std::uint64_t>(now_ns() - stamp, ~0u)));
      ++got;
      spin_for(work_ns);
    }
  });

  pin(g.cpu_pub);
  while (pub.serving() == 0)
    pub.collect();
  const std::uint64_t t0   = now_ns();
  const std::uint64_t end  = t0 + static_cast<std::uint64_t>(g.secs * 1e9);
  std::uint64_t       sent = 0;
  while (now_ns() < end) {
    auto loan = pub.loan();
    if (!loan)
      continue;
    const std::uint64_t stamp = now_ns();
    std::memcpy(loan.data(), &stamp, sizeof stamp);
    (void)pub.publish(std::move(loan), 64);
    ++sent;
  }
  const double secs = static_cast<double>(now_ns() - t0) / 1e9;
  stop.store(true, std::memory_order_release);
  consumer.join();
  pub.collect();

  std::sort(age.begin(), age.end());
  const auto pct = [&](double p) {
    return age.empty() ? 0u
                       : age[static_cast<std::size_t>(p * static_cast<double>(age.size() - 1))];
  };
  std::printf("bench=stream delivery=%s work_ns=%llu pub_mmsg=%.2f got_mmsg=%.3f "
              "got_pct=%.2f age_p50=%u age_p99=%u\n",
              name(delivery), static_cast<unsigned long long>(work_ns),
              static_cast<double>(sent) / secs / 1e6, static_cast<double>(got) / secs / 1e6,
              sent ? 100.0 * static_cast<double>(got) / static_cast<double>(sent) : 0.0, pct(0.5),
              pct(0.99));
}

} // namespace

int main(int argc, char **argv) {
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    const char       *v = i + 1 < argc ? argv[i + 1] : "0";
    if (a == "--secs")
      g.secs = std::atof(v), ++i;
    else if (a == "--cpu-pub")
      g.cpu_pub = std::atoi(v), ++i;
    else if (a == "--cpu-sub")
      g.cpu_sub = std::atoi(v), ++i;
    else {
      std::fprintf(stderr, "usage: bench_direct [--secs 1] [--cpu-pub 5] [--cpu-sub 6]\n");
      return 2;
    }
  }
  cost(zd::Delivery::kQueue);
  cost(zd::Delivery::kLatest);
  for (const std::uint64_t work : {0ull, 2000ull})
    for (const auto delivery : {zd::Delivery::kQueue, zd::Delivery::kLatest})
      stream(delivery, work);
  return 0;
}
