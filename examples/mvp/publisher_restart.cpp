// Use case: the publisher stops, or restarts.
//
// A publisher that stops leaves what it delivered with its subscribers: they take it, then see
// SubscriberState::kPublisherGone. A restarted publisher is a new incarnation of the topic; a
// subscription to the old one stays ended, and the application subscribes again. Between
// processes, TopicClient::publisher_alive() turns false and the application connects again.
#include <cstdint>
#include <cstdio>
#include <cstring>

#include "zc/direct/direct.hpp"

namespace zd = zc::direct;

struct Cfg {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = 4;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 4;
  static constexpr std::size_t   kBufferSize  = 64;
};

void join(zd::Publisher<Cfg> &pub, zd::Subscriber<Cfg> &sub) {
  while (sub.state() != zd::SubscriberState::kServing) {
    pub.collect();
    sub.refresh();
  }
}

void publish(zd::Publisher<Cfg> &pub, std::uint32_t value) {
  auto loan = pub.loan();
  std::memcpy(loan.data(), &value, sizeof value);
  (void)pub.publish(std::move(loan), sizeof value);
}

int main() {
  zd::LocalDomain<Cfg> domain("/demo/heartbeat"); // the topic outlives its publishers
  bool                 drained = false;

  {
    zd::Subscriber<Cfg> sub = domain.subscribe(0);
    {
      zd::Publisher<Cfg> pub = domain.publisher(); // incarnation 1
      join(pub, sub);
      for (std::uint32_t i = 1; i <= 3; ++i)
        publish(pub, i);
    } // the publisher stops

    unsigned taken = 0;
    while (auto sample = sub.take()) // what it delivered before it stopped
      ++taken;

    std::printf("after the stop: took %u samples, then '%s'\n", taken, zd::to_string(sub.state()));
    drained = taken == 3 && sub.state() == zd::SubscriberState::kPublisherGone;
  } // the old subscription ends

  zd::Publisher<Cfg>  pub = domain.publisher();  // restarted: incarnation 2
  zd::Subscriber<Cfg> sub = domain.subscribe(0); // subscribe again
  join(pub, sub);
  publish(pub, 4);

  auto sample = sub.take();
  std::printf("after the restart: incarnation %u delivers sample %llu\n", pub.incarnation(),
              sample ? static_cast<unsigned long long>(sample->seq()) : 0ull);
  return drained && sample && pub.incarnation() == 2 ? 0 : 1;
}
