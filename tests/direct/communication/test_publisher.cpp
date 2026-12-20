// Publisher and Subscriber in one process: delivery, accounting, lifecycle.
#include <algorithm>
#include <array>
#include <atomic>
#include <thread>
#include <type_traits>
#include <vector>

#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

using Pub = Publisher<Small>;
using Sub = Subscriber<Small>;

ZT_TEST(direct_every_subscriber_reads_the_publishers_own_buffer) {
  LocalDomain<Small> d("/test/basic");
  auto               pub = d.publisher();
  auto               a   = d.subscribe(0);
  auto               b   = d.subscribe(1);
  pump(pub, a, b);
  ZT_CHECK(a.state() == SubscriberState::kServing && b.state() == SubscriberState::kServing);

  const auto r = send(pub, 7);
  ZT_CHECK(r && r.receivers == 2);

  auto x = a.take();
  auto y = b.take();
  ZT_CHECK(x && y && x->data() == y->data() && value_of(*x) == 7);
  ZT_CHECK(x->seq() == 1 && x->skipped() == 0);
}

ZT_TEST(direct_a_subscriber_holding_its_grant_costs_nobody_else) {
  LocalDomain<Small> d("/test/grant");
  auto               pub  = d.publisher();
  auto               slow = d.subscribe(0);
  auto               fast = d.subscribe(1);
  pump(pub, slow, fast);

  std::vector<Sub::Sample> pinned;
  for (std::uint32_t i = 1; i <= 50; ++i) {
    ZT_CHECK(send(pub, i)); // the publisher always finds a buffer: the isolation rule
    while (auto s = fast.take())
      ZT_CHECK(value_of(*s) == i);
    if (auto s = slow.take())
      pinned.push_back(std::move(*s)); // never released
  }

  ZT_CHECK(pinned.size() == Small::kGrant && pub.held(0) == Small::kGrant);
  ZT_CHECK(pub.stats(0).dropped == 50 - Small::kGrant && pub.stats(1).dropped == 0);

  ZT_CHECK(pub.check_invariants());
}

ZT_TEST(direct_loss_is_visible_to_the_subscriber_itself) {
  LocalDomain<Small> d("/test/loss");
  auto               pub = d.publisher();
  auto               sub = d.subscribe(0);
  pump(pub, sub);

  for (std::uint32_t i = 1; i <= 5; ++i)
    (void)send(pub, i); // grant 2: samples 3, 4, 5 are dropped

  std::vector<Sub::Sample> held;
  while (auto s = sub.take())
    held.push_back(std::move(*s));
  held.clear();

  (void)send(pub, 6);
  auto s = sub.take();
  ZT_CHECK(s && value_of(*s) == 6 && s->seq() == 6 && s->skipped() == 3);
  ZT_CHECK(sub.stats().skipped == 3 && sub.counters().dropped == 3);
}

ZT_TEST(direct_a_gap_too_long_for_the_descriptor_tag_is_still_exact) {
  LocalDomain<Small> d("/test/long_gap");
  auto               pub = d.publisher();
  auto               sub = d.subscribe(0);
  pump(pub, sub);

  constexpr std::uint32_t kLost = 70000; // more than the tag's 16 bits can count
  (void)send(pub, 1);
  (void)send(pub, 2);
  auto a = sub.take();
  auto b = sub.take(); // the grant is held: everything below is dropped

  for (std::uint32_t i = 0; i < kLost; ++i)
    (void)send(pub, 3 + i);
  ZT_CHECK(sub.counters().dropped == kLost);

  a.reset();
  (void)send(pub, 3 + kLost); // posted behind a kLongGap tag
  auto c = sub.take();
  ZT_CHECK(c && c->seq() == 3 + kLost && c->skipped() == kLost);

  b.reset();
  (void)send(pub, 4 + kLost); // a short gap again: numbered from the tag
  auto e = sub.take();
  ZT_CHECK(e && e->seq() == 4 + kLost && e->skipped() == 0);

  ZT_CHECK(sub.stats().skipped == kLost && sub.stats().out_of_order == 0);
}

ZT_TEST(direct_loans_are_move_only_and_come_back_when_dropped) {
  static_assert(!std::is_copy_constructible_v<Pub::Loan>);
  static_assert(!std::is_copy_constructible_v<Sub::Sample>);

  LocalDomain<Small> d("/test/raii");
  auto               pub = d.publisher();

  {
    auto loan = pub.loan();
    ZT_CHECK(loan && pub.loans_out() == 1);
  } // neither published nor cancelled

  ZT_CHECK(pub.loans_out() == 0 && pub.free_buffers() == 5 && pub.check_invariants());
}

ZT_TEST(direct_misuse_is_refused_and_counted_never_executed) {
  LocalDomain<Small> d("/test/misuse");
  auto               pub = d.publisher(OnMisuse::kCount);
  auto               sub = d.subscribe(0);
  pump(pub, sub);

  auto loan   = pub.loan();
  auto second = pub.loan(); // kWorking = 1
  ZT_CHECK(loan && !second && pub.misuse().count(Misuse::kWorkingExceeded) == 1);

  ZT_CHECK(pub.publish(std::move(loan), 0).status == PublishStatus::kRefused);
  ZT_CHECK(loan && pub.misuse().count(Misuse::kInvalidSize) == 1); // still ours
  ZT_CHECK(pub.publish(std::move(loan), 1000).status == PublishStatus::kRefused);

  Pub::Loan empty;
  ZT_CHECK(pub.publish(std::move(empty), 8).status == PublishStatus::kRefused);
  ZT_CHECK(pub.misuse().count(Misuse::kNotALoan) == 1);

  ZT_CHECK(pub.publish(std::move(loan), 8)); // a valid publish still works
  ZT_CHECK(!loan);                           // consumed
  ZT_CHECK(pub.publish(std::move(loan), 8).status == PublishStatus::kRefused); // twice: refused

  ZT_CHECK(pub.misuse().total() == 5 && pub.check_invariants());
}

ZT_TEST(direct_a_loan_of_another_publisher_is_refused) {
  LocalDomain<Small> d1("/test/one"), d2("/test/two");
  auto               p1 = d1.publisher(OnMisuse::kCount);
  auto               p2 = d2.publisher(OnMisuse::kCount);

  auto foreign = p2.loan();
  ZT_CHECK(p1.publish(std::move(foreign), 8).status == PublishStatus::kRefused);
  ZT_CHECK(foreign && p1.misuse().count(Misuse::kForeignLoan) == 1);

  ZT_CHECK(p1.check_invariants() && p2.check_invariants());
}

ZT_TEST(direct_routing_to_a_subset_reaches_only_that_subset) {
  LocalDomain<Small> d("/test/route");
  auto               pub = d.publisher();
  auto               a   = d.subscribe(0);
  auto               b   = d.subscribe(1);
  pump(pub, a, b);

  ZT_CHECK(send(pub, 1, 16, zc::bit(1)).receivers == 1);
  ZT_CHECK(!a.take() && b.take());
}

ZT_TEST(direct_leave_returns_everything_and_frees_the_slot) {
  LocalDomain<Small> d("/test/leave");
  auto               pub = d.publisher();

  {
    auto sub = d.subscribe(0);
    pump(pub, sub);

    (void)send(pub, 1);
    (void)send(pub, 2);
    auto s = sub.take();

    sub.leave(); // deferred: one sample is still being read
    ZT_CHECK(sub.state() == SubscriberState::kServing);

    s.reset(); // last sample released: now it leaves
    ZT_CHECK(sub.state() == SubscriberState::kLeft);

    pub.collect();
    ZT_CHECK(pub.slot_free(0) && pub.free_buffers() == 5);
  }

  auto again = d.subscribe(0); // the slot can be used again at once
  pump(pub, again);
  ZT_CHECK(again.state() == SubscriberState::kServing && send(pub, 3).receivers == 1);
  ZT_CHECK(pub.stats(0).incarnations == 2 && pub.check_invariants());
}

ZT_TEST(direct_a_destroyed_subscriber_frees_its_slot_even_before_joining) {
  LocalDomain<Small> d("/test/gone");
  auto               pub = d.publisher();

  { auto sub = d.subscribe(0); } // gone before the publisher ever saw it
  pub.collect();

  auto next = d.subscribe(0);
  pump(pub, next);
  ZT_CHECK(next.state() == SubscriberState::kServing);
}

ZT_TEST(direct_a_second_subscriber_for_a_taken_slot_is_refused) {
  LocalDomain<Small> d("/test/busy");
  auto               pub    = d.publisher();
  auto               first  = d.subscribe(0);
  auto               second = d.subscribe(0);
  ZT_CHECK(second.state() == SubscriberState::kRefused && second.refusal() == Refusal::kSlotBusy);
  ZT_CHECK(!second.take());
}

ZT_TEST(direct_a_subscriber_without_a_slot_gets_the_lowest_free_one) {
  LocalDomain<Wide> d("/test/any_slot"); // three slots
  auto              pub    = d.publisher();
  auto              pinned = d.subscribe(1);
  auto              first  = d.subscribe();
  ZT_CHECK(first.slot() == 0);

  {
    auto third = d.subscribe({Delivery::kLatest});
    ZT_CHECK(third.slot() == 2); // slot 1 is pinned

    auto none = d.subscribe(); // every slot is held
    ZT_CHECK(none.state() == SubscriberState::kRefused && none.refusal() == Refusal::kSlotBusy);
    ZT_CHECK(none.slot() == d.kSlots && !none.take());
    ZT_CHECK(d.subscribe(0).refusal() == Refusal::kSlotBusy); // pinning sees the same claims
  }

  auto again = d.subscribe(); // the slot given up is the lowest free one again
  ZT_CHECK(again.slot() == 2);

  pump(pub, pinned, first, again);
  ZT_CHECK(first.state() == SubscriberState::kServing &&
           again.state() == SubscriberState::kServing);
  ZT_CHECK(send(pub, 7, 16, zc::bit(first.slot())).receivers == 1); // addressed by the slot it got
  auto s = first.take();
  ZT_CHECK(s && value_of(*s) == 7 && !again.take() && !pinned.take());
  ZT_CHECK(pub.check_invariants());
}

ZT_TEST(threads_subscribers_asking_for_any_slot_at_once_get_distinct_slots) {
  constexpr unsigned kSlots   = LocalDomain<Wide>::kSlots;
  constexpr unsigned kThreads = kSlots + 1; // one more than there are slots

  for (int round = 0; round < 20; ++round) {
    LocalDomain<Wide>              d("/test/any_slot_race");
    std::array<unsigned, kThreads> got{};
    std::atomic<unsigned>          ready{0}, subscribed{0}, refused{0};
    std::vector<std::thread>       threads;

    for (unsigned i = 0; i < kThreads; ++i)
      threads.emplace_back([&, i] {
        ready.fetch_add(1);
        while (ready.load() < kThreads) // ask together
          std::this_thread::yield();

        auto sub = d.subscribe();
        got[i]   = sub.slot();
        refused.fetch_add(sub.state() == SubscriberState::kRefused ? 1 : 0);

        subscribed.fetch_add(1);
        while (subscribed.load() < kThreads) // keep the slot until everybody has one or none
          std::this_thread::yield();
      });
    for (auto &t : threads)
      t.join();

    std::sort(got.begin(), got.end());
    for (unsigned i = 0; i < kThreads; ++i)
      ZT_CHECK(got[i] == i); // every slot once, and kSlots for the one refused
    ZT_CHECK(refused.load() == 1);
  }
}

ZT_TEST(direct_reset_needs_a_proof_for_the_current_incarnation) {
  LocalDomain<Small> d("/test/reset");
  auto               pub  = d.publisher();
  auto               hung = d.subscribe(0);
  pump(pub, hung);

  (void)send(pub, 1);
  auto s = hung.take(); // then it stops: never releases, never leaves

  const std::uint32_t epoch = pub.epoch(0);
  ZT_CHECK(!pub.reset(ProofOfDeath::unverified(0, epoch + 1))); // not this incarnation
  ZT_CHECK(pub.held(0) == 1);

  ZT_CHECK(pub.reset(ProofOfDeath::unverified(0, epoch)));
  ZT_CHECK(pub.slot_free(0) && pub.held(0) == 0 && pub.free_buffers() == 5);
  ZT_CHECK(hung.refresh() == SubscriberState::kRevoked && !hung.take());

  ZT_CHECK(pub.check_invariants());
}

ZT_TEST(direct_a_publisher_restart_is_noticed_by_its_subscribers) {
  LocalDomain<Small> d("/test/restart");
  auto               sub = d.subscribe(0);

  {
    auto pub = d.publisher();
    pump(pub, sub);
    ZT_CHECK(sub.state() == SubscriberState::kServing);
  }

  ZT_CHECK(sub.refresh() == SubscriberState::kPublisherGone);
}

ZT_TEST(direct_samples_published_before_the_publisher_stops_are_still_taken) {
  LocalDomain<Small> d("/test/drain");
  auto               queue  = d.subscribe(0);
  auto               latest = d.subscribe(1, {Delivery::kLatest});

  {
    auto pub = d.publisher();
    pump(pub, queue, latest);
    (void)send(pub, 1);
    (void)send(pub, 2);
  } // the publisher stops right after its last publish

  // Even a subscriber that looks at its state first gets everything delivered.
  ZT_CHECK(queue.refresh() == SubscriberState::kServing);
  auto a = queue.take();
  auto b = queue.take();
  ZT_CHECK(a && b && value_of(*a) == 1 && value_of(*b) == 2);
  ZT_CHECK(!queue.take() && queue.state() == SubscriberState::kPublisherGone);

  auto newest = latest.take();
  ZT_CHECK(newest && value_of(*newest) == 2);
  ZT_CHECK(!latest.take() && latest.state() == SubscriberState::kPublisherGone);
}

ZT_TEST(direct_a_sample_outliving_its_subscriber_becomes_empty) {
  LocalDomain<Small>         d("/test/outlive");
  auto                       pub = d.publisher();
  std::optional<Sub::Sample> kept;

  {
    auto sub = d.subscribe(0);
    pump(pub, sub);

    (void)send(pub, 9);
    kept = sub.take();
    ZT_CHECK(kept && *kept);
  }

  ZT_CHECK(kept && !*kept && kept->data() == nullptr); // no dangling pointer

  pub.collect();
  ZT_CHECK(pub.free_buffers() == 5 && pub.check_invariants());
}
