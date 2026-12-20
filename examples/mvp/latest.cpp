// Use case: a slow subscriber that always works on the newest sample.
//
// With Delivery::kLatest the publisher offers only its newest sample, through a mailbox word, and
// takes back an older offer that was not taken. A subscriber that needs 2 ms per sample while the
// publisher publishes every 100 us never reads a stale sample and never makes the publisher wait.
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>

#include "zc/direct/direct.hpp"

namespace zd = zc::direct;
using namespace std::chrono_literals;

struct Cfg {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = 2; // one sample being read + one offered
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 2;
  static constexpr std::size_t   kBufferSize  = 64;
};

constexpr std::uint32_t kLast = 200;

int main() {
  zd::LocalDomain<Cfg>       domain("/demo/position");
  zd::Publisher<Cfg>         pub = domain.publisher();
  std::atomic<std::uint32_t> published{0};
  std::uint32_t              taken = 0, stale = 0, last = 0;

  std::thread slow([&] {
    zd::Subscriber<Cfg>::Options options;
    options.delivery        = zd::Delivery::kLatest;
    zd::Subscriber<Cfg> sub = domain.subscribe(0, options);

    while (last != kLast) {
      const std::uint32_t newest = published.load();
      if (auto sample = sub.take()) {
        std::memcpy(&last, sample->data(), sizeof last);
        stale += last < newest ? 1 : 0; // older than what was published before take()
        ++taken;
        std::this_thread::sleep_for(2ms); // slow work on the sample
      } else {
        std::this_thread::yield();
      }
    }

    std::printf("took %u of %u samples, %llu superseded while it worked, %u stale\n", taken, kLast,
                static_cast<unsigned long long>(sub.stats().skipped), stale);
  });

  while (pub.serving() == 0)
    pub.collect();

  for (std::uint32_t i = 1; i <= kLast; ++i) {
    auto loan = pub.loan();
    std::memcpy(loan.data(), &i, sizeof i);
    (void)pub.publish(std::move(loan), sizeof i); // replaces the offer that was not taken
    published.store(i);
    std::this_thread::sleep_for(100us);
  }

  slow.join();
  return last == kLast && stale == 0 ? 0 : 1;
}
