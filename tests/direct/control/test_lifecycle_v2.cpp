// Objects wired by hand, the way a rendezvous does it, so that a test can play
// a faulty or stale subscriber writing straight into its own objects.
//
// This is test_lifecycle.cpp for include_v2/, where a subscriber has one object of its own and no mailbox:
// the tests are the same, except for the one about the mailbox.
#include <memory>

#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

namespace {

using L   = Layout<Small>;
using Pub = Publisher<Small>;
using Sub = Subscriber<Small>;

// One subscriber incarnation's own object.
struct Incarnation {
  zc::direct::detail::PageMemory own_memory{sizeof(L::SubscriberBlock)};

  L::SubscriberBlock *own = L::construct<L::SubscriberBlock>(own_memory.get());
};

struct Manual {
  zc::direct::detail::PageMemory block_memory{sizeof(L::PublisherBlock)};
  zc::direct::detail::PageMemory pool_memory{sizeof(L::Pool)};

  L::PublisherBlock *block = L::construct<L::PublisherBlock>(block_memory.get());
  L::Pool           *pool  = L::construct<L::Pool>(pool_memory.get());
  Pub pub{Pub::Wiring{block, pool}, Pub::Options{"/test/manual", 0, OnMisuse::kCount, nullptr}};

  std::unique_ptr<Sub> join(unsigned slot, Incarnation &inc, Delivery delivery = Delivery::kQueue,
                            bool wakeups = false) {
    Sub::Wiring w;
    w.block = block;
    w.pool  = pool;
    w.own   = inc.own;
    w.slot  = slot;
    w.epoch = pub.attach(slot, inc.own);

    auto sub = std::make_unique<Sub>(
        w, Sub::Options{delivery, wakeups, 0, Integrity::kQM, OnMisuse::kCount});

    pub.collect(); // admits the join
    sub->refresh();

    return sub;
  }
};

} // namespace

ZT_TEST(direct_a_forged_return_cuts_off_only_the_offender_and_frees_what_it_held) {
  Manual      m;
  Incarnation bad_objects, good_objects;
  auto        bad  = m.join(0, bad_objects);
  auto        good = m.join(1, good_objects);

  (void)send(m.pub, 1);
  auto held = bad->take();
  ZT_CHECK(held.has_value() && m.pub.held(0) == 1);

  bad_objects.own->used.idx.store(7); // seven returns for one descriptor in flight
  m.pub.collect();
  ZT_CHECK(m.pub.phase(0) == SlotPhase::kFaulted && m.pub.stats(0).faults == 1);
  ZT_CHECK(m.pub.held(0) == 0); // only the offender could be hurt by taking it back
  ZT_CHECK(bad->refresh() == SubscriberState::kRevoked);

  ZT_CHECK(m.pub.phase(1) == SlotPhase::kServing); // the other slot did not notice
  ZT_CHECK(send(m.pub, 2).receivers == 1);
  while (auto s = good->take())
    ZT_CHECK(value_of(*s) <= 2);

  ZT_CHECK(m.pub.check_invariants());
}

ZT_TEST(direct_a_claim_of_something_never_offered_costs_only_that_slot) {
  Manual      m;
  Incarnation bad_objects, good_objects;
  auto        bad  = m.join(0, bad_objects, Delivery::kLatest);
  auto        good = m.join(1, good_objects, Delivery::kLatest);

  (void)send(m.pub, 1);
  bad_objects.own->claim.store(pack_offer(3, 999)); // never offered: compared, and ignored
  (void)send(m.pub, 2);
  ZT_CHECK(m.pub.phase(0) == SlotPhase::kServing && m.pub.phase(1) == SlotPhase::kServing);
  ZT_CHECK(m.pub.held(0) == 1 && m.pub.stats(0).superseded == 1);

  auto s = good->take();
  ZT_CHECK(s && value_of(*s) == 2 && s->skipped() == 1);

  ZT_CHECK(m.pub.check_invariants());
}

// Claims everything, or writes nonsense, and never gives anything back. It loses its own grant. The publisher
// keeps a buffer for every sample, and the other subscriber gets each of them.
ZT_TEST(direct_false_claims_cost_only_the_grant_of_whoever_makes_them) {
  Manual      m;
  Incarnation bad_objects, good_objects;
  auto        bad  = m.join(0, bad_objects, Delivery::kLatest);
  auto        good = m.join(1, good_objects, Delivery::kLatest);

  std::uint64_t x = 88172645463325252ull;
  for (std::uint32_t v = 1; v <= 20000; ++v) {
    x ^= x << 13, x ^= x >> 7, x ^= x << 17;
    const std::uint64_t offered = m.block->slots[0].offer.load();
    bad_objects.own->claim.store(x % 4 == 0 ? x : x % 4 == 1 ? offered | kClosing : offered);

    ZT_CHECK(send(m.pub, v).receivers >= 1);
    auto s = good->take();
    ZT_CHECK(s && value_of(*s) == v && s->skipped() == 0);
    ZT_CHECK(m.pub.held(0) <= Small::kGrant && m.pub.phase(0) == SlotPhase::kServing);
  }

  ZT_CHECK(m.pub.stats(0).dropped > 0 && m.pub.stats(1).dropped == 0);
  ZT_CHECK(m.pub.check_invariants());
}

// The publisher finds the claim while it takes the offer back: the sample is the subscriber's.
ZT_TEST(direct_a_claim_that_the_publisher_sees_in_time_is_granted) {
  Manual      m;
  Incarnation objects;
  auto        sub  = m.join(0, objects, Delivery::kLatest);
  auto       &slot = m.block->slots[0];

  (void)send(m.pub, 1);
  const std::uint64_t first = slot.offer.load();
  objects.own->claim.store(first);

  (void)send(m.pub, 2);
  ZT_CHECK(slot.granted.load() == first && m.pub.held(0) == 2 && m.pub.stats(0).superseded == 0);

  (void)send(m.pub, 3); // nobody claimed 2: replaced
  ZT_CHECK(slot.granted.load() == first && m.pub.held(0) == 2 && m.pub.stats(0).superseded == 1);
  ZT_CHECK(m.pub.check_invariants());
}

// The grant is full, so the new sample is skipped. But the one before was claimed and is granted now, and the
// subscriber may have gone to sleep not knowing that.
ZT_TEST(direct_a_granted_claim_wakes_the_subscriber_although_its_grant_is_full) {
  Incarnation objects; // first: the publisher looks there for sleepers until it is gone
  Manual      m;
  auto        sub  = m.join(0, objects, Delivery::kLatest, true);
  auto       &slot = m.block->slots[0];

  (void)send(m.pub, 1);
  auto held = sub->take();
  ZT_CHECK(held.has_value());

  (void)send(m.pub, 2);
  const std::uint64_t second = slot.offer.load();
  objects.own->claim.store(second);
  objects.own->sleeping.store(1);

  const std::uint32_t wakes = slot.wake.load();
  ZT_CHECK(send(m.pub, 3).receivers == 0 && m.pub.stats(0).dropped == 1);
  ZT_CHECK(slot.granted.load() == second && slot.offer.load() == 0);
  ZT_CHECK(slot.wake.load() == wakes + 1);

  ZT_CHECK(send(m.pub, 4).receivers == 0 && slot.wake.load() == wakes + 1); // nothing new to tell
  ZT_CHECK(m.pub.check_invariants());
}

ZT_TEST(direct_a_stale_incarnation_cannot_disturb_its_successor) {
  Manual      m;
  Incarnation old_objects;
  auto        old = m.join(0, old_objects);

  (void)send(m.pub, 1);
  auto stale = old->take();
  ZT_CHECK(stale.has_value());
  ZT_CHECK(m.pub.reset(ProofOfDeath::unverified(0, m.pub.epoch(0)))); // wrongly declared dead

  Incarnation new_objects; // every incarnation brings fresh objects
  auto        fresh = m.join(0, new_objects);
  ZT_CHECK(fresh->state() == SubscriberState::kServing);

  stale.reset(); // the old one wakes up and releases: into its own old block
  old_objects.own->used.idx.store(50);
  (void)send(m.pub, 2);
  m.pub.collect();
  ZT_CHECK(m.pub.phase(0) == SlotPhase::kServing); // the successor was not blamed

  auto s = fresh->take();
  ZT_CHECK(s && value_of(*s) == 2);
  ZT_CHECK(old->refresh() == SubscriberState::kRevoked);

  ZT_CHECK(m.pub.check_invariants());
}

ZT_TEST(direct_attach_refuses_objects_that_are_not_what_the_layout_expects) {
  Manual      m;
  Incarnation inc;

  inc.own->tag.fingerprint ^= 1; // another configuration or library version
  ZT_CHECK(m.pub.attach(0, inc.own) == 0);

  Incarnation ok;
  ZT_CHECK(m.pub.attach(0, ok.own) != 0);

  Incarnation twice;
  ZT_CHECK(m.pub.attach(0, twice.own) == 0); // slot taken
}

ZT_TEST(direct_a_subscriber_refuses_a_publisher_of_another_type) {
  Manual      m;
  Incarnation inc;

  Sub::Wiring w;
  w.block = m.block;
  w.pool  = m.pool;
  w.own   = inc.own;
  w.epoch = m.pub.attach(0, inc.own);

  Sub wrong(w, Sub::Options{Delivery::kQueue, false, 0x1234, Integrity::kQM, OnMisuse::kCount});
  ZT_CHECK(wrong.state() == SubscriberState::kRefused && wrong.refusal() == Refusal::kTypeMismatch);
}
