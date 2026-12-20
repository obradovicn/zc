// Publish/subscribe between threads over one direct topic: no hub, no routing
// thread. The publisher owns its buffers; every subscriber reads them in place
// through a channel of its own.
//
//   slot 0  queue delivery, sleeps in wait_for() while idle: every sample, in
//           order
//   slot 1  latest delivery, 1 ms of work per sample: whatever it takes is the
//           newest sample published so far
//   slot 2  queue delivery, hangs after a while holding its whole grant. The
//           publisher and the other slots do not notice. When its owner finally
//           destroys it (in-process, proof enough that it is gone), the slot is
//           reset, its buffers come back, and a successor joins the same slot.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>
#include <vector>

#include "zc/direct/direct.hpp"

namespace {

namespace zd = zc::direct;

struct Cfg {
  static constexpr unsigned      kSubscribers = 3;
  static constexpr unsigned      kGrant       = 4; // buffers one subscriber may hold
  static constexpr unsigned      kWorking     = 1; // loans the publisher holds at once
  static constexpr std::uint16_t kRing        = 8;
  static constexpr std::size_t   kBufferSize  = 256;
  // kPool defaults to the isolation minimum, 3 x 4 + 1 = 13 buffers: whatever
  // the subscribers hold, the publisher always finds one free.
};
using Sub = zd::Subscriber<Cfg>;

constexpr std::uint64_t kSamples     = 4000;
constexpr std::uint64_t kHangAfter   = 50; // samples slot 2 reads before it hangs
constexpr std::uint64_t kSuccessorAt = kSamples / 2;

struct Reading {
  std::uint64_t n; // 1, 2, 3, ... in publishing order
  double        value[8];
  std::uint64_t check;
};

std::uint64_t check_of(const Reading &r) {
  std::uint64_t h = r.n * 0x9E3779B97F4A7C15ull;
  for (double v : r.value)
    h = (h ^ static_cast<std::uint64_t>(v * 1000.0)) * 1099511628211ull;
  return h;
}

struct Seen {
  std::uint64_t received = 0, skipped = 0, damaged = 0, reordered = 0, last = 0;

  void add(const Sub::Sample &s) {
    Reading r{};
    std::memcpy(&r, s.data(), sizeof r);
    damaged += s.size() != sizeof r || r.check != check_of(r);
    reordered += r.n <= last;
    last = r.n;
    skipped += s.skipped();
    ++received;
  }
  bool clean() const { return received > 0 && damaged == 0 && reordered == 0; }
};

} // namespace

int main() {
  zd::LocalDomain<Cfg>       domain("/demo/readings");
  auto                       pub = domain.publisher();
  std::atomic<std::uint64_t> published{0};
  std::atomic<bool>          done{false}, hanging{false}, destroy_hung{false};
  Seen                       fast, slow, hung, successor;
  std::uint64_t              stale = 0; // latest: samples older than the newest at take time

  std::thread t_fast([&] {
    auto sub = domain.subscribe(0, {zd::Delivery::kQueue, /*wakeups=*/true});

    while (!done.load(std::memory_order_acquire)) {
      if (auto s = sub.take())
        fast.add(*s);
      else
        sub.wait_for(std::chrono::milliseconds(1)); // sleeps until a sample comes
    }

    while (auto s = sub.take())
      fast.add(*s);
  });

  std::thread t_slow([&] {
    auto sub = domain.subscribe(1, {zd::Delivery::kLatest});

    while (!done.load(std::memory_order_acquire)) {
      const std::uint64_t newest = published.load(std::memory_order_acquire);
      if (auto s = sub.take()) {
        slow.add(*s);
        stale += slow.last < newest;
        std::this_thread::sleep_for(std::chrono::milliseconds(1)); // slow work
      } else {
        std::this_thread::yield();
      }
    }
  });

  std::thread t_hung([&] {
    std::vector<Sub::Sample> pinned; // outlives `sub`: destroyed while holding them
    auto                     sub = domain.subscribe(2);

    while (pinned.size() < Cfg::kGrant) {
      if (auto s = sub.take()) {
        hung.add(*s);
        if (hung.received > kHangAfter)
          pinned.push_back(std::move(*s));
      }
    }

    hanging.store(true, std::memory_order_release);
    while (!destroy_hung.load(std::memory_order_acquire))
      std::this_thread::sleep_for(std::chrono::milliseconds(1)); // hung
  });

  while (pub.serving() != 0b111) // all three joined
    pub.collect();

  std::thread   t_successor;
  std::uint64_t failed_loans    = 0;
  unsigned      held_while_hung = 0;

  for (std::uint64_t n = 1; n <= kSamples; ++n) {
    auto loan = pub.loan();
    if (!loan) { // cannot happen: the pool is never short (Traits::kIsolated)
      ++failed_loans;
      continue;
    }

    Reading r{n, {}, 0};
    for (unsigned i = 0; i < 8; ++i)
      r.value[i] = static_cast<double>(n) + 0.125 * i;
    r.check = check_of(r);
    std::memcpy(loan.data(), &r, sizeof r);

    (void)pub.publish(std::move(loan), sizeof r);
    published.store(n, std::memory_order_release);

    if (hanging.load(std::memory_order_acquire) && !destroy_hung.load())
      held_while_hung = std::max(held_while_hung, pub.held(2));

    if (n == kSuccessorAt) {
      destroy_hung.store(true, std::memory_order_release);
      t_hung.join(); // its Subscriber is destroyed still holding its grant
      t_successor = std::thread([&] {
        auto sub = domain.subscribe(2); // joins once the publisher reset the slot

        while (!done.load(std::memory_order_acquire)) {
          if (auto s = sub.take())
            successor.add(*s);
          else
            std::this_thread::yield();
        }

        while (auto s = sub.take())
          successor.add(*s);
      });
    }

    std::this_thread::sleep_for(std::chrono::microseconds(50));
  }

  done.store(true, std::memory_order_release);
  t_fast.join();
  t_slow.join();
  t_successor.join();

  for (int i = 0; i < 3 && pub.serving() != 0; ++i)
    pub.collect(); // every subscriber is gone: their channels close

  std::printf("published %llu samples, %llu loans refused\n",
              static_cast<unsigned long long>(kSamples),
              static_cast<unsigned long long>(failed_loans));
  std::printf("slot 0 queue:   %llu received, %llu skipped\n",
              static_cast<unsigned long long>(fast.received),
              static_cast<unsigned long long>(fast.skipped));
  std::printf("slot 1 latest:  %llu received, %llu superseded while it worked, "
              "%llu older than the newest\n",
              static_cast<unsigned long long>(slow.received),
              static_cast<unsigned long long>(slow.skipped),
              static_cast<unsigned long long>(stale));
  std::printf("slot 2 hung:    held %u of its grant of %u, the others carried on\n",
              held_while_hung, Cfg::kGrant);
  std::printf("slot 2 again:   %llu received by the successor (incarnation %u)\n",
              static_cast<unsigned long long>(successor.received), pub.stats(2).incarnations);
  std::printf("buffers free:   %zu of %u\n", pub.free_buffers(), zd::Traits<Cfg>::kPool);

  const bool ok = failed_loans == 0 && fast.clean() && slow.clean() && slow.skipped > 0 &&
                  stale == 0 && held_while_hung == Cfg::kGrant && successor.clean() &&
                  pub.stats(2).incarnations == 2 && pub.check_invariants() &&
                  pub.free_buffers() == zd::Traits<Cfg>::kPool;
  std::printf("%s\n", ok ? "ok" : "FAILED");
  return ok ? 0 : 1;
}
