// Use case: typed samples described in IDL.
//
// idl/demo.zidl describes WheelSpeed and the topic that carries it; tools/zidl generates
// idl/demo.zidl.hpp with the plain struct, layout checks, validate() and WheelSpeedTopic, which
// is also the topic's Config. A typed loan is a WheelSpeed constructed in the loaned buffer; a
// typed sample is the publisher's WheelSpeed, read in place.
#include <cstdio>

#include "demo.zidl.hpp" // python3 tools/zidl/zidl.py idl/demo.zidl -o idl/demo.zidl.hpp
#include "zc/direct/direct.hpp"

namespace zd = zc::direct;
using Topic  = demo::WheelSpeedTopic; // name, type id, Config and validate() from the IDL
using RawPub = zd::Publisher<Topic>;
using RawSub = zd::Subscriber<Topic>;

int main() {
  zd::LocalDomain<Topic> domain  = zd::make_local_domain<Topic>(); // "/chassis/wheel_speed"
  RawPub                 raw_pub = domain.publisher();
  RawSub                 raw_sub = domain.subscribe(0); // expects the topic's type id

  zd::TypedPublisher<Topic>  pub(raw_pub);
  zd::TypedSubscriber<Topic> sub(raw_sub);

  while (raw_sub.state() != zd::SubscriberState::kServing) { // join, in one thread
    raw_pub.collect();
    raw_sub.refresh();
  }

  zd::TypedPublisher<Topic>::Loan loan = pub.loan(); // a WheelSpeed{} in the loaned buffer
  loan->stamp_ns                       = 1'000'000;
  loan->speed_mps[0]                   = 12.5f;
  loan->speed_mps[1]                   = 12.4f;
  loan->health                         = demo::Health::ok;
  loan->counter                        = 1;
  (void)pub.publish(std::move(loan)); // the size is sizeof(WheelSpeed)

  auto sample = sub.take(); // checked by validate(): the enum value is a known one
  if (!sample)
    return 1;

  const demo::WheelSpeed &speed = **sample; // the publisher's struct, in place
  std::printf("%.*s: front left %.1f m/s, counter %u\n", static_cast<int>(Topic::kName.size()),
              Topic::kName.data(), speed.speed_mps[0], speed.counter);
  return speed.counter == 1 ? 0 : 1;
}
