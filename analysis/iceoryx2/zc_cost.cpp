// Single-threaded cost of one sample on one core: loan, publish, take, release,
// the same steps as iceoryx2_cost.rs.
//
//   g++ -std=c++17 -O2 -DNDEBUG -I../../include zc_cost.cpp -o zc_cost -pthread
//   taskset -c 9 ./zc_cost [SAMPLES] [REPETITIONS]
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>

#include "zc/direct/direct.hpp"

namespace zd = zc::direct;
struct Cfg {
  static constexpr unsigned kSubscribers = 1;
  static constexpr unsigned kGrant = 32;
  static constexpr unsigned kWorking = 1;
  static constexpr std::uint16_t kRing = 32;
  static constexpr std::size_t kBufferSize = 4096;
};

int main(int argc, char **argv) {
  const long n = argc > 1 ? std::atol(argv[1]) : 2000000;
  const int reps = argc > 2 ? std::atoi(argv[2]) : 5;
  zd::LocalDomain<Cfg> d("/st/cost");
  auto pub = d.publisher();
  auto sub = d.subscribe(0, {zd::Delivery::kQueue});
  while (sub.refresh() != zd::SubscriberState::kServing)
    pub.collect();
  unsigned long taken = 0;
  auto step = [&] {
    (void)pub.publish(pub.loan(), 64);
    if (auto s = sub.take())
      taken += s->size() != 0;
  };
  for (long i = 0; i < std::min(n, 100000L); ++i)
    step();
  double best = 1e18;
  for (int r = 0; r < reps; ++r) {
    const auto t0 = std::chrono::steady_clock::now();
    for (long i = 0; i < n; ++i)
      step();
    best = std::min(best, std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - t0).count() / static_cast<double>(n));
  }
  std::printf("bench=st_cost impl=zc_direct_v2 n=%ld ns_per_sample=%.1f%s\n", n, best, taken ? "" : " error=nothing_taken");
  return taken ? 0 : 1;
}
