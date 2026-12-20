// Use case: a reader that needs more integrity than its publisher is developed to.
//
// The publisher declares its integrity (WheelSpeedTopic: integrity = B in the IDL). A subscriber
// that may read in place only from publishers of integrity D sets zero_copy_integrity. Its zero-copy
// take() is then refused, and it reads checked private copies instead: a copy that the publisher
// can no longer change between the check and the use.
#include <cstdio>

#include "demo.zidl.hpp"
#include "zc/direct/direct.hpp"

namespace zd = zc::direct;
using Topic  = demo::WheelSpeedTopic;

int main() {
  zd::LocalDomain<Topic> domain  = zd::make_local_domain<Topic>();
  zd::Publisher<Topic>   raw_pub = domain.publisher();

  zd::Subscriber<Topic>::Options options;
  options.zero_copy_integrity   = zd::Integrity::kD; // in place only from integrity D publishers
  zd::Subscriber<Topic> raw_sub = domain.subscribe(0, options);

  zd::TypedPublisher<Topic>  pub(raw_pub);
  zd::TypedSubscriber<Topic> sub(raw_sub);

  while (raw_sub.state() != zd::SubscriberState::kServing) {
    raw_pub.collect();
    raw_sub.refresh();
  }

  auto loan          = pub.loan();
  loan->speed_mps[0] = 27.8f;
  loan->health       = demo::Health::ok;
  (void)pub.publish(std::move(loan));

  const char *const level[] = {"QM", "A", "B", "C", "D"}; // Integrity, in order
  std::printf("publisher developed to %s, zero copy allowed: %s\n",
              level[static_cast<int>(raw_sub.publisher_integrity())],
              raw_sub.zero_copy_allowed() ? "yes" : "no");

  float speed = 0.f;
  if (raw_sub.zero_copy_allowed()) {
    if (auto sample = sub.take()) // in place
      speed = (*sample)->speed_mps[0];
  } else {
    zd::TypedSubscriber<Topic>::Snapshot copy; // private memory; reuse it for every take
    if (sub.take_snapshot(copy))               // copied, then checked
      speed = copy.value().speed_mps[0];
  }

  std::printf("speed %.1f m/s\n", speed);
  return !raw_sub.zero_copy_allowed() && speed == 27.8f ? 0 : 1;
}
