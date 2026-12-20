// Latest delivery: a slow subscriber skips what it was too slow for but always
// gets the newest sample, and never costs anybody else a buffer.
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

using Sub = Subscriber<Wide>;

ZT_TEST(latest_a_slow_subscriber_gets_the_newest_sample) {
  LocalDomain<Wide> d("/test/latest");
  auto              pub = d.publisher();
  auto              sub = d.subscribe(0, {Delivery::kLatest});
  pump(pub, sub);

  for (std::uint32_t i = 1; i <= 10; ++i)
    (void)send(pub, i); // the subscriber is busy elsewhere

  auto s = sub.take();
  ZT_CHECK(s && value_of(*s) == 10 && s->seq() == 10 && s->skipped() == 9);
  ZT_CHECK(sub.counters().superseded == 9 && !sub.take()); // nothing older is left

  ZT_CHECK(pub.held(0) == 1 && pub.check_invariants());
}

ZT_TEST(latest_offers_keep_coming_while_the_subscriber_holds_a_sample) {
  LocalDomain<Wide> d("/test/latest_hold");
  auto              pub = d.publisher();
  auto              sub = d.subscribe(0, {Delivery::kLatest});
  pump(pub, sub);

  (void)send(pub, 1);
  auto working = sub.take(); // processing sample 1 for a long time

  for (std::uint32_t i = 2; i <= 6; ++i)
    (void)send(pub, i);

  working.reset();
  auto s = sub.take();
  ZT_CHECK(s && value_of(*s) == 6 && s->skipped() == 4);
}

ZT_TEST(latest_respects_the_grant_and_resumes_after_a_release) {
  LocalDomain<Wide> d("/test/latest_grant");
  auto              pub = d.publisher();
  auto              sub = d.subscribe(0, {Delivery::kLatest});
  pump(pub, sub);

  std::vector<Sub::Sample> held;
  for (std::uint32_t i = 1; i <= 3; ++i) { // grant 3: hold three
    (void)send(pub, i);
    held.push_back(std::move(*sub.take()));
  }
  ZT_CHECK(pub.held(0) == Wide::kGrant);

  ZT_CHECK(send(pub, 4).receivers == 0 && pub.stats(0).dropped == 1); // no room to offer

  held.erase(held.begin());
  (void)send(pub, 5); // loan() collected the return first
  auto s = sub.take();
  ZT_CHECK(s && value_of(*s) == 5 && s->skipped() == 1);

  ZT_CHECK(pub.check_invariants());
}

ZT_TEST(latest_and_queue_subscribers_share_one_publisher) {
  LocalDomain<Wide> d("/test/mixed");
  auto              pub    = d.publisher();
  auto              queue  = d.subscribe(0, {Delivery::kQueue});
  auto              latest = d.subscribe(1, {Delivery::kLatest});
  pump(pub, queue, latest);

  for (std::uint32_t i = 1; i <= 3; ++i)
    (void)send(pub, i);

  std::uint32_t expect = 1;
  while (auto s = queue.take())
    ZT_CHECK(value_of(*s) == expect++);
  ZT_CHECK(expect == 4);

  auto s = latest.take();
  ZT_CHECK(s && value_of(*s) == 3);
}

ZT_TEST(threads_queue_subscribers_get_samples_intact_in_order_and_accounted) {
  constexpr std::uint32_t kN = 200000;
  LocalDomain<Wide>       d("/test/threads_queue");
  auto                    pub  = d.publisher();
  auto                    fast = d.subscribe(0);
  auto                    slow = d.subscribe(1);
  pump(pub, fast, slow);

  std::atomic<bool> stop{false};
  struct Result {
    std::uint64_t got = 0, reordered = 0, gaps = 0;
    std::uint32_t last = 0;
  } results[2];

  auto consume = [&](Sub &sub, Result &r, bool is_slow) {
    std::uint32_t last = 0;
    while (!stop.load(std::memory_order_relaxed)) {
      auto s = sub.take();
      if (!s) {
        std::this_thread::yield();
        continue;
      }

      const std::uint32_t v = value_of(*s);
      if (v <= last)
        ++r.reordered;
      r.gaps += s->skipped();
      last   = v;
      r.last = v;
      ++r.got;

      if (is_slow && r.got % 64 == 0)
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
  };

  std::thread t0(consume, std::ref(fast), std::ref(results[0]), false);
  std::thread t1(consume, std::ref(slow), std::ref(results[1]), true);

  for (std::uint32_t i = 1; i <= kN; ++i)
    (void)send_once(pub, i);

  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  stop = true;
  t0.join();
  t1.join();
  pub.collect();

  for (unsigned c = 0; c < 2; ++c) {
    const auto &st = pub.stats(c);
    ZT_CHECK(results[c].reordered == 0);
    ZT_CHECK(st.delivered + st.dropped == kN && results[c].got == st.delivered);
    // Every drop is visible to the subscriber: as a gap in the sample numbers,
    // or, after its last sample, in the dropped counter it can read.
    ZT_CHECK(results[c].gaps + (kN - results[c].last) == st.dropped);
  }

  ZT_CHECK(pub.free_buffers() == Traits<Wide>::kPool && pub.check_invariants());
  std::printf("    (slow subscriber: %llu of %u dropped, all of them visible to it)\n",
              static_cast<unsigned long long>(pub.stats(1).dropped), kN);
}

ZT_TEST(threads_a_slow_latest_subscriber_always_ends_on_the_newest_sample) {
  constexpr std::uint32_t kN = 100000;
  LocalDomain<Wide>       d("/test/threads_latest");
  auto                    pub = d.publisher();
  auto                    sub = d.subscribe(0, {Delivery::kLatest});
  pump(pub, sub);

  std::atomic<bool> done{false};
  std::uint32_t     last = 0, reordered = 0, taken = 0;

  std::thread consumer([&] {
    for (;;) {
      const bool finished = done.load(std::memory_order_acquire);
      if (auto s = sub.take()) {
        const std::uint32_t v = value_of(*s);
        reordered += v <= last;
        last = v;
        ++taken;
        std::this_thread::sleep_for(std::chrono::microseconds(20)); // slow work
      } else if (finished) {
        return;
      }
    }
  });

  for (std::uint32_t i = 1; i <= kN; ++i)
    (void)send_once(pub, i);
  done.store(true, std::memory_order_release);
  consumer.join();
  pub.collect();

  ZT_CHECK(reordered == 0 && last == kN); // it ended on the newest sample
  ZT_CHECK(taken < kN && pub.stats(0).superseded > 0);

  ZT_CHECK(pub.free_buffers() == Traits<Wide>::kPool && pub.check_invariants());
  std::printf("    (latest subscriber took %u of %u samples and ended on the newest)\n", taken, kN);
}

ZT_TEST(threads_a_sleeping_subscriber_is_woken_for_every_sample) {
  constexpr std::uint32_t kN = 2000;
  LocalDomain<Wide>       d("/test/wakeups");
  auto                    pub = d.publisher();
  auto                    sub = d.subscribe(0, {Delivery::kQueue, true});
  pump(pub, sub);

  std::uint32_t got = 0;

  std::thread consumer([&] {
    while (got < kN && sub.wait_for(std::chrono::seconds(2)))
      while (auto s = sub.take())
        ++got;
  });

  for (std::uint32_t i = 1; i <= kN; ++i) {
    (void)send_once(pub, i);
    if (i % 100 == 0)
      std::this_thread::sleep_for(std::chrono::microseconds(200)); // let it fall asleep
  }

  consumer.join();
  ZT_CHECK(got + pub.stats(0).dropped == kN);
}

ZT_TEST(threads_a_waiting_subscriber_notices_its_publisher_stopping) {
  LocalDomain<Wide> d("/test/stop_wakes");
  auto              sub = d.subscribe(0, {Delivery::kQueue, true});

  std::atomic<bool> serving{false};
  std::thread       owner([&] {
    auto pub = d.publisher();
    while (pub.serving() == 0)
      pub.collect();
    serving = true;
    std::this_thread::sleep_for(std::chrono::milliseconds(50)); // it falls asleep
  });                                                           // the publisher stops

  while (sub.refresh() != SubscriberState::kServing || !serving)
    std::this_thread::yield();
  const auto t0     = std::chrono::steady_clock::now();
  const bool got    = sub.wait_for(std::chrono::seconds(10));
  const auto waited = std::chrono::steady_clock::now() - t0;

  owner.join();
  ZT_CHECK(!got && sub.state() == SubscriberState::kPublisherGone);
  ZT_CHECK(waited < std::chrono::seconds(5)); // woken, not timed out
}
