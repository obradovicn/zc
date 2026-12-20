// Use case: publish and subscribe between threads of one process.
//
// The publisher lends a buffer from its pool, the application writes the sample into it, and
// publish() hands the same buffer to the subscriber, which reads it in place. Nothing is copied.
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>

#include "zc/direct/direct.hpp"

namespace zd = zc::direct;

// Everything about a topic is fixed at compile time.
struct Cfg {
  static constexpr unsigned      kSubscribers = 1;  // channel slots
  static constexpr unsigned      kGrant       = 4;  // samples one subscriber may hold at once
  static constexpr unsigned      kWorking     = 1;  // loans the publisher may hold at once
  static constexpr std::uint16_t kRing        = 4;  // descriptors per channel (>= kGrant)
  static constexpr std::size_t   kBufferSize  = 64; // bytes per sample buffer
};

int main() {
  zd::LocalDomain<Cfg> domain("/demo/counter"); // owns the topic's memory in this process
  zd::Publisher<Cfg>   pub = domain.publisher();
  std::atomic<bool>    done{false};
  bool                 in_order = true;

  std::thread reader([&] {
    zd::Subscriber<Cfg> sub  = domain.subscribe(); // the lowest free slot, queue delivery
    std::uint32_t       last = 0;

    auto read = [&](const zd::Subscriber<Cfg>::Sample &sample) {
      std::uint32_t value = 0;
      std::memcpy(&value, sample.data(), sizeof value); // data() points into the publisher's buffer
      in_order = in_order && value > last;
      last     = value;
    };

    while (!done.load()) {
      if (auto sample = sub.take()) // the buffer goes back when `sample` is destroyed
        read(*sample);
      else
        std::this_thread::yield();
    }
    while (auto sample = sub.take()) // what was published before `done`
      read(*sample);

    std::printf("received %llu, skipped %llu, last %u\n",
                static_cast<unsigned long long>(sub.stats().received),
                static_cast<unsigned long long>(sub.stats().skipped), last);
  });

  while (pub.serving() == 0) // collect() admits the subscriber once it has joined
    pub.collect();

  for (std::uint32_t i = 1; i <= 1000; ++i) {
    zd::Publisher<Cfg>::Loan loan = pub.loan(); // a free buffer of the pool
    std::memcpy(loan.data(), &i, sizeof i);     // write the sample in place
    (void)pub.publish(std::move(loan), sizeof i);
    std::this_thread::sleep_for(std::chrono::microseconds(10)); // a sensor's rate
  }

  done = true;
  reader.join();
  return in_order ? 0 : 1;
}
