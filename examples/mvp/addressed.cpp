// Use case: send a sample to some subscribers only.
//
// publish() takes a mask of slots. Only the addressed subscribers that are joined and have grant
// left receive the sample; the result says how many did. Addressing is routing, not access
// control: every subscriber of a topic maps the whole pool read-only.
#include <cstdint>
#include <cstdio>
#include <cstring>

#include "zc/direct/direct.hpp"

namespace zd = zc::direct;

struct Cfg {
  static constexpr unsigned      kSubscribers = 3;
  static constexpr unsigned      kGrant       = 2;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 2;
  static constexpr std::size_t   kBufferSize  = 64;
};

int main() {
  zd::LocalDomain<Cfg> domain("/demo/commands");
  zd::Publisher<Cfg>   pub  = domain.publisher();
  zd::Subscriber<Cfg>  left = domain.subscribe(0), middle = domain.subscribe(1),
                      right = domain.subscribe(2);

  // One thread plays every part here, so it drives the join handshake itself.
  while (pub.serving() != 0b111) {
    pub.collect();
    left.refresh();
    middle.refresh();
    right.refresh();
  }

  auto loan = pub.loan();
  std::strcpy(reinterpret_cast<char *>(loan.data()), "outer wheels only");
  const zd::PublishResult result =
      pub.publish(std::move(loan), 18, zc::bit(0) | zc::bit(2)); // slots 0 and 2

  const bool l = left.take().has_value();
  const bool m = middle.take().has_value();
  const bool r = right.take().has_value();

  std::printf("delivered to %u subscribers: left %s, middle %s, right %s\n", result.receivers,
              l ? "yes" : "no", m ? "yes" : "no", r ? "yes" : "no");
  return result && result.receivers == 2 && l && !m && r ? 0 : 1;
}
