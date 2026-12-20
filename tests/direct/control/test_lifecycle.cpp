// Objects wired by hand, the way a rendezvous does it, so that a test can play
// a faulty or stale subscriber writing straight into its own objects.
#include <memory>

#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

namespace {

using L   = Layout<Small>;
using Pub = Publisher<Small>;
using Sub = Subscriber<Small>;

// One subscriber incarnation's own objects.
struct Incarnation {
  zc::direct::detail::PageMemory own_memory{sizeof(L::SubscriberBlock)};
  zc::direct::detail::PageMemory mailbox_memory{sizeof(L::Mailbox)};

  L::SubscriberBlock *own     = L::construct<L::SubscriberBlock>(own_memory.get());
  L::Mailbox         *mailbox = L::construct<L::Mailbox>(mailbox_memory.get());
};

struct Manual {
  zc::direct::detail::PageMemory block_memory{sizeof(L::PublisherBlock)};
  zc::direct::detail::PageMemory pool_memory{sizeof(L::Pool)};

  L::PublisherBlock *block = L::construct<L::PublisherBlock>(block_memory.get());
  L::Pool           *pool  = L::construct<L::Pool>(pool_memory.get());
  Pub pub{Pub::Wiring{block, pool}, Pub::Options{"/test/manual", 0, OnMisuse::kCount, nullptr}};

  std::unique_ptr<Sub> join(unsigned slot, Incarnation &inc, Delivery delivery = Delivery::kQueue) {
    Sub::Wiring w;
    w.block   = block;
    w.pool    = pool;
    w.own     = inc.own;
    w.mailbox = inc.mailbox;
    w.slot    = slot;
    w.epoch   = pub.attach(slot, inc.own, inc.mailbox);

    auto sub = std::make_unique<Sub>(
        w, Sub::Options{delivery, false, 0, Integrity::kQM, OnMisuse::kCount});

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
  ZT_CHECK(m.pub.phase(0) == ChannelPhase::kFaulted && m.pub.stats(0).faults == 1);
  ZT_CHECK(m.pub.held(0) == 0); // only the offender could be hurt by taking it back
  ZT_CHECK(bad->refresh() == SubscriberState::kRevoked);

  ZT_CHECK(m.pub.phase(1) == ChannelPhase::kServing); // the other channel did not notice
  ZT_CHECK(send(m.pub, 2).receivers == 1);
  while (auto s = good->take())
    ZT_CHECK(value_of(*s) <= 2);

  ZT_CHECK(m.pub.check_invariants());
}

ZT_TEST(direct_a_corrupted_mailbox_cuts_off_only_that_channel) {
  Manual      m;
  Incarnation bad_objects, good_objects;
  auto        bad  = m.join(0, bad_objects, Delivery::kLatest);
  auto        good = m.join(1, good_objects, Delivery::kLatest);

  (void)send(m.pub, 1);
  bad_objects.mailbox->slot.store(pack_offer(3, 999)); // never offered
  (void)send(m.pub, 2);
  ZT_CHECK(m.pub.phase(0) == ChannelPhase::kFaulted && m.pub.phase(1) == ChannelPhase::kServing);

  auto s = good->take();
  ZT_CHECK(s && value_of(*s) == 2 && s->skipped() == 1);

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
  ZT_CHECK(m.pub.phase(0) == ChannelPhase::kServing); // the successor was not blamed

  auto s = fresh->take();
  ZT_CHECK(s && value_of(*s) == 2);
  ZT_CHECK(old->refresh() == SubscriberState::kRevoked);

  ZT_CHECK(m.pub.check_invariants());
}

ZT_TEST(direct_attach_refuses_objects_that_are_not_what_the_layout_expects) {
  Manual      m;
  Incarnation inc;

  inc.own->tag.fingerprint ^= 1; // another configuration or library version
  ZT_CHECK(m.pub.attach(0, inc.own, inc.mailbox) == 0);

  Incarnation ok;
  ZT_CHECK(m.pub.attach(0, ok.own, ok.mailbox) != 0);

  Incarnation twice;
  ZT_CHECK(m.pub.attach(0, twice.own, twice.mailbox) == 0); // slot taken
}

ZT_TEST(direct_a_subscriber_refuses_a_publisher_of_another_type) {
  Manual      m;
  Incarnation inc;

  Sub::Wiring w;
  w.block   = m.block;
  w.pool    = m.pool;
  w.own     = inc.own;
  w.mailbox = inc.mailbox;
  w.epoch   = m.pub.attach(0, inc.own, inc.mailbox);

  Sub wrong(w, Sub::Options{Delivery::kQueue, false, 0x1234, Integrity::kQM, OnMisuse::kCount});
  ZT_CHECK(wrong.state() == SubscriberState::kRefused && wrong.refusal() == Refusal::kTypeMismatch);
}
