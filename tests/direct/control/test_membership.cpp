// The membership of a publisher's slots, driven by hand: a test plays the subscriber by writing
// into its own block.
#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;
using zc::bit;

namespace {

using L = Layout<Small>;
using M = Membership<Small>;

struct World {
  zc::direct::detail::PageMemory block_memory{sizeof(L::PublisherBlock)};
  zc::direct::detail::PageMemory own_memory{sizeof(L::SubscriberBlock)};

  L::PublisherBlock  *block = L::construct<L::PublisherBlock>(block_memory.get());
  L::SubscriberBlock *own   = L::construct<L::SubscriberBlock>(own_memory.get());
  M                   members{block};

  World() { members.restart(); }

  std::uint64_t status(unsigned slot) { return block->channel[slot].status.load(); }

  // What a real subscriber announces before it quotes the epoch.
  void join(std::uint32_t epoch, Delivery d = Delivery::kQueue) {
    own->delivery.store(static_cast<std::uint32_t>(d));
    own->join_epoch.store(epoch);
  }
};

} // namespace

ZT_TEST(membership_starts_closed_and_free) {
  World w;

  ZT_CHECK(w.members.slot_free(0) && w.members.slot_free(1));
  ZT_CHECK(w.members.serving() == 0 && w.members.joining() == 0);
  ZT_CHECK(w.status(0) == channel_status(0, ChannelPhase::kClosed));
}

ZT_TEST(membership_serves_a_slot_only_after_the_subscriber_quotes_the_epoch) {
  World w;

  const std::uint32_t epoch = w.members.open(0, w.own);
  ZT_CHECK(epoch == 1 && w.members.phase(0) == ChannelPhase::kOpen);
  ZT_CHECK(w.members.joining() == bit(0) && !w.members.slot_free(0));
  ZT_CHECK(w.status(0) == channel_status(1, ChannelPhase::kOpen));

  Delivery d = Delivery::kQueue;
  ZT_CHECK(w.members.admit(0, d) == M::Admission::kPending);

  w.own->delivery.store(static_cast<std::uint32_t>(Delivery::kLatest));
  w.own->wakeups.store(1);
  w.own->join_epoch.store(epoch);

  ZT_CHECK(w.members.admit(0, d) == M::Admission::kAdmitted && d == Delivery::kLatest);
  ZT_CHECK(w.members.serving() == bit(0) && w.members.joining() == 0);
  ZT_CHECK(w.members.wakeups() == bit(0));
  ZT_CHECK(w.status(0) == channel_status(1, ChannelPhase::kServing));
}

ZT_TEST(membership_refuses_a_delivery_that_does_not_exist) {
  World w;

  const std::uint32_t epoch = w.members.open(0, w.own);
  w.own->delivery.store(77);
  w.own->join_epoch.store(epoch);

  Delivery d = Delivery::kQueue;
  ZT_CHECK(w.members.admit(0, d) == M::Admission::kBadDelivery);
  ZT_CHECK(w.members.serving() == 0);
}

ZT_TEST(membership_notices_a_leave_and_a_stale_leave_does_not_count) {
  World w;

  const std::uint32_t epoch = w.members.open(0, w.own);
  w.join(epoch);
  Delivery d = Delivery::kQueue;
  ZT_CHECK(w.members.admit(0, d) == M::Admission::kAdmitted);

  w.own->leave_epoch.store(epoch + 1);
  ZT_CHECK(!w.members.left(0));

  w.own->leave_epoch.store(epoch);
  ZT_CHECK(w.members.left(0));

  w.members.close(0, ChannelPhase::kClosed);
  ZT_CHECK(w.members.slot_free(0) && w.members.serving() == 0 && w.members.wakeups() == 0);
  ZT_CHECK(w.status(0) == channel_status(epoch, ChannelPhase::kClosed));
}

ZT_TEST(membership_epochs_go_on_after_a_close_and_across_publishers) {
  World w;

  ZT_CHECK(w.members.open(1, w.own) == 1);
  w.members.close(1, ChannelPhase::kFaulted);
  ZT_CHECK(w.members.slot_free(1) && w.members.phase(1) == ChannelPhase::kFaulted);
  ZT_CHECK(w.members.open(1, w.own) == 2);

  M successor{w.block}; // a new publisher on the same block
  successor.restart();
  ZT_CHECK(successor.epoch(1) == 2 && successor.open(1, w.own) == 3);
}

ZT_TEST(membership_stop_all_stops_serving_slots_and_closes_the_rest) {
  World w;

  const std::uint32_t epoch = w.members.open(0, w.own);
  w.join(epoch);
  Delivery d = Delivery::kQueue;
  ZT_CHECK(w.members.admit(0, d) == M::Admission::kAdmitted);
  (void)w.members.open(1, w.own);

  w.members.stop_all();
  ZT_CHECK(w.status(0) == channel_status(epoch, ChannelPhase::kStopped));
  ZT_CHECK(w.status(1) == channel_status(1, ChannelPhase::kClosed));
}
