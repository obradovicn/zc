// A publisher may let a subscriber in, send, and stop before that subscriber looks again. The subscriber
// then still believes it is joining, but it was served: what was delivered to it must reach it.
#include <memory>

#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

namespace {

struct Unnoticed {
  LocalDomain<Small>                domain{"/test/stop_unnoticed"};
  std::unique_ptr<Publisher<Small>> pub{new Publisher<Small>(domain.publisher())};
  Subscriber<Small>                 sub;

  explicit Unnoticed(Delivery delivery) : sub(domain.subscribe(0, {delivery})) {
    pub->collect();      // attaches
    (void)sub.refresh(); // joins
    pub->collect();      // lets it in; the subscriber has not seen that yet
  }
};

} // namespace

ZT_TEST(stop_unnoticed_queue_hands_out_everything_then_reports_the_publisher_gone) {
  Unnoticed t(Delivery::kQueue);
  ZT_CHECK(t.sub.state() == SubscriberState::kJoining);

  ZT_CHECK(send(*t.pub, 1).receivers == 1);
  ZT_CHECK(send(*t.pub, 2).receivers == 1);
  t.pub.reset();

  for (std::uint32_t expected : {1u, 2u}) {
    auto s = t.sub.take();
    ZT_CHECK(s && value_of(*s) == expected);
  }
  ZT_CHECK(!t.sub.take());
  ZT_CHECK(t.sub.refresh() == SubscriberState::kPublisherGone);
}

ZT_TEST(stop_unnoticed_latest_hands_out_the_newest) {
  Unnoticed t(Delivery::kLatest);

  (void)send(*t.pub, 1);
  (void)send(*t.pub, 2);
  t.pub.reset();

  {
    auto s = t.sub.take();
    ZT_CHECK(s && value_of(*s) == 2);
  }
  ZT_CHECK(!t.sub.take());
  ZT_CHECK(t.sub.refresh() == SubscriberState::kPublisherGone);
}

ZT_TEST(stop_unnoticed_refresh_says_serving_while_samples_wait) {
  Unnoticed t(Delivery::kQueue);

  (void)send(*t.pub, 1);
  t.pub.reset();

  ZT_CHECK(t.sub.refresh() == SubscriberState::kServing);
  ZT_CHECK(t.sub.refresh() == SubscriberState::kServing); // still waiting
  ZT_CHECK(bool(t.sub.take()));
  ZT_CHECK(t.sub.refresh() == SubscriberState::kPublisherGone);
}

ZT_TEST(stop_unnoticed_with_nothing_sent_reports_the_publisher_gone) {
  Unnoticed t(Delivery::kQueue);
  t.pub.reset();

  ZT_CHECK(t.sub.refresh() == SubscriberState::kPublisherGone);
  ZT_CHECK(!t.sub.take());
}

ZT_TEST(stop_unnoticed_does_not_hand_out_samples_of_a_restarted_publisher) {
  Unnoticed t(Delivery::kQueue);
  (void)send(*t.pub, 1);
  t.pub.reset();
  t.pub.reset(new Publisher<Small>(t.domain.publisher())); // the next incarnation

  ZT_CHECK(!t.sub.take());
  ZT_CHECK(t.sub.refresh() == SubscriberState::kPublisherGone);
}
