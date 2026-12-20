// Use case: a slow or hung subscriber costs nobody else, and sees exactly what it missed.
//
// Each subscriber may hold at most kGrant samples. While one holds its whole grant, the publisher
// drops new samples for that subscriber only, and counts them. Every sample carries its number,
// so the subscriber sees the gap when it catches up. The pool holds every grant plus the
// publisher's loans (Traits::kIsolationMinimum), so loan() never fails because of a subscriber.
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <vector>

#include "zc/direct/direct.hpp"

namespace zd = zc::direct;

struct Cfg {
  static constexpr unsigned      kSubscribers = 2;
  static constexpr unsigned      kGrant       = 2;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 2;
  static constexpr std::size_t   kBufferSize  = 64;
  // kPool defaults to kSubscribers * kGrant + kWorking = 5 buffers
};
using Sample = zd::Subscriber<Cfg>::Sample;

bool publish(zd::Publisher<Cfg> &pub, std::uint32_t value) {
  auto loan = pub.loan();
  if (!loan)
    return false;
  std::memcpy(loan.data(), &value, sizeof value);
  (void)pub.publish(std::move(loan), sizeof value);
  return true;
}

int main() {
  zd::LocalDomain<Cfg> domain("/demo/telemetry");
  zd::Publisher<Cfg>   pub   = domain.publisher();
  zd::Subscriber<Cfg>  fast  = domain.subscribe(0);
  zd::Subscriber<Cfg>  stuck = domain.subscribe(1);

  while (pub.serving() != 0b11) {
    pub.collect();
    fast.refresh();
    stuck.refresh();
  }

  std::vector<Sample> pinned; // `stuck` keeps what it takes: it hangs, holding its grant
  unsigned            fast_got = 0, loans_failed = 0;

  for (std::uint32_t i = 1; i <= 10; ++i) {
    loans_failed += publish(pub, i) ? 0 : 1;

    if (auto sample = fast.take()) // released at the end of this statement
      ++fast_got;
    if (auto sample = stuck.take())
      pinned.push_back(std::move(*sample));
  }

  pub.collect(); // brings the publisher's numbers up to date
  std::printf("fast got %u of 10, loans failed %u\n", fast_got, loans_failed);
  std::printf("stuck holds %zu samples, %llu dropped for it (publisher: %llu dropped, %zu of %u "
              "buffers free)\n",
              pinned.size(), static_cast<unsigned long long>(stuck.counters().dropped),
              static_cast<unsigned long long>(pub.stats(1).dropped), pub.free_buffers(),
              zd::Traits<Cfg>::kPool);

  pinned.clear(); // `stuck` recovers and gives its samples back
  (void)publish(pub, 11);

  auto next = stuck.take();
  if (!next)
    return 1;
  std::printf("stuck reads sample %llu, and learns it missed %llu before it\n",
              static_cast<unsigned long long>(next->seq()),
              static_cast<unsigned long long>(next->skipped()));

  return fast_got == 10 && loans_failed == 0 && next->seq() == 11 && next->skipped() == 8 ? 0 : 1;
}
