// Shared helpers for the zc::direct tests.
#pragma once

#include <cstdint>
#include <cstring>
#include <thread>

#include "zc/direct/direct.hpp"

namespace zt::direct {

using namespace zc::direct;

// 2 subscribers x grant 2 + 1 working loan = 5 buffers: exactly the isolation minimum.
struct Small {
  static constexpr unsigned      kSubscribers = 2;
  static constexpr unsigned      kGrant       = 2;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 4;
  static constexpr std::size_t   kBufferSize  = 64;
};

// The ring is deeper than the grant: the grant, not the ring, limits a subscriber.
struct Wide {
  static constexpr unsigned      kSubscribers = 3;
  static constexpr unsigned      kGrant       = 3;
  static constexpr unsigned      kWorking     = 2;
  static constexpr std::uint16_t kRing        = 8;
  static constexpr std::size_t   kBufferSize  = 128;
};

// Lets the join handshake finish in single-threaded tests: the publisher
// attaches, the subscriber joins, the publisher admits.
template <class Pub, class... Subs> void pump(Pub &pub, Subs &...subs) {
  for (int i = 0; i < 3; ++i) {
    pub.collect();
    (subs.refresh(), ...);
  }
}

template <class Pub>
PublishResult send(Pub &pub, std::uint32_t value, std::uint32_t size = 16,
                   zc::Mask to = Pub::kEveryone) {
  auto loan = pub.loan();
  if (!loan)
    return PublishResult{};
  std::memcpy(loan.data(), &value, sizeof value);
  return pub.publish(std::move(loan), size, to);
}

// Publishes once; waits only for a loan (a drop for a full grant is final).
template <class Pub> PublishResult send_once(Pub &pub, std::uint32_t value) {
  auto loan = pub.loan();
  while (!loan) {
    std::this_thread::yield();
    loan = pub.loan();
  }
  std::memcpy(loan.data(), &value, sizeof value);
  return pub.publish(std::move(loan), 16);
}

template <class S> std::uint32_t value_of(const S &sample) {
  std::uint32_t v = 0;
  std::memcpy(&v, sample.data(), sizeof v);
  return v;
}

} // namespace zt::direct
