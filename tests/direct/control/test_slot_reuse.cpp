// Subscribers of one process that come and go in several threads at once: LocalDomain recycles their objects,
// and a slot must be free again when its subscriber is gone, and only then.
//
// LocalDomain::closed() once read the slot number after it had given the registration away, so that it could
// free the slot of somebody else and leave its own taken for ever. The moment is short: run this with
// ZC_SANITIZE=thread too, which sees the race itself.
#include <array>
#include <atomic>
#include <chrono>
#include <thread>

#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;
using Clock = std::chrono::steady_clock;

namespace {

constexpr unsigned kThreads = Wide::kSubscribers;

// Runs `visit(thread, round)` in every thread while the publisher admits and dismisses subscribers. Then every
// slot must be free.
template <class Visit> void come_and_go(LocalDomain<Wide> &d, Visit visit) {
  auto                              pub = d.publisher(OnMisuse::kCount);
  std::atomic<unsigned>             running{kThreads};
  std::array<std::thread, kThreads> threads;

  for (unsigned t = 0; t < kThreads; ++t)
    threads[t] = std::thread([&, t] {
      for (unsigned round = 0; round < 4000; ++round)
        visit(t, round);
      --running;
    });
  while (running != 0)
    pub.collect();
  for (auto &t : threads)
    t.join();

  for (unsigned slot = 0; slot < kThreads; ++slot) {
    auto sub = d.subscribe(slot);
    ZT_CHECK(sub.state() != SubscriberState::kRefused); // nobody holds it any more
    pump(pub, sub);
    ZT_CHECK(sub.state() == SubscriberState::kServing);
  }
  ZT_CHECK(pub.check_invariants());
}

// Every other time the subscriber stays until it is admitted; else it leaves at once.
template <class Sub> void stay(Sub &sub, unsigned round) {
  const auto end = Clock::now() + std::chrono::seconds(5);
  while (round % 2 == 0 && sub.refresh() == SubscriberState::kJoining && Clock::now() < end)
    std::this_thread::yield();
}

} // namespace

ZT_TEST(slot_reuse_a_thread_gets_the_slot_that_it_just_left) {
  LocalDomain<Wide>     d("/test/slot_reuse/own");
  std::atomic<unsigned> refused{0};

  come_and_go(d, [&](unsigned thread, unsigned round) {
    auto sub = d.subscribe(thread); // nobody else asks for this one
    refused += sub.state() == SubscriberState::kRefused;
    stay(sub, round);
  });
  ZT_CHECK(refused == 0);
}

ZT_TEST(slot_reuse_a_slot_is_never_given_to_two_subscribers) {
  LocalDomain<Wide>                           d("/test/slot_reuse/any");
  std::array<std::atomic<unsigned>, kThreads> holders{};
  std::atomic<unsigned>                       shared{0};

  come_and_go(d, [&](unsigned, unsigned round) {
    auto sub = d.subscribe();
    if (sub.state() == SubscriberState::kRefused)
      return; // the others changed places while it looked
    shared += holders[sub.slot()].fetch_add(1) != 0;
    stay(sub, round);
    --holders[sub.slot()];
  });
  ZT_CHECK(shared == 0);
}
