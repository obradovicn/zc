// Use case: a subscriber that sleeps until a sample arrives, instead of polling.
//
// With Options::wakeups the subscriber may block in wait_for() on a futex. The publisher wakes only
// subscribers that announced they are about to sleep, so a polling subscriber costs it nothing.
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
  static constexpr unsigned      kGrant       = 4;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 4;
  static constexpr std::size_t   kBufferSize  = 64;
};

int main() {
  zd::LocalDomain<Cfg> domain("/demo/events");
  zd::Publisher<Cfg>   pub    = domain.publisher();
  int                  events = 0;

  std::thread reader([&] {
    zd::Subscriber<Cfg>::Options options;
    options.wakeups         = true; // allow wait_for() to sleep
    zd::Subscriber<Cfg> sub = domain.subscribe(0, options);

    while (events < 5) {
      if (!sub.wait_for(1s)) { // sleeps until a sample comes, at most 1 s
        if (sub.state() != zd::SubscriberState::kJoining &&
            sub.state() != zd::SubscriberState::kServing)
          break; // the channel will never deliver again
        continue;
      }

      while (auto sample = sub.take()) {
        char text[16] = {};
        std::memcpy(text, sample->data(), sizeof text - 1);
        std::printf("woken for '%s'\n", text);
        ++events;
      }
    }
  });

  while (pub.serving() == 0)
    pub.collect();

  for (int i = 1; i <= 5; ++i) {
    std::this_thread::sleep_for(20ms); // events are rare: the reader sleeps in between

    if (auto loan = pub.loan()) { // never empty here: the pool is never short (Traits::kIsolated)
      std::snprintf(reinterpret_cast<char *>(loan.data()), Cfg::kBufferSize, "event %d", i);
      (void)pub.publish(std::move(loan), 16); // wakes the reader if it sleeps
    }
  }

  reader.join();
  return events == 5 ? 0 : 1;
}
