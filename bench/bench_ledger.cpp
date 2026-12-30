// BufferLedger against BufferLedgerV2: what one sample costs in the ledger alone.
//
//   bench_ledger [--cpu 5] [--reps 101]
//
// One sample is: lend, check the loan, publish to the subscribers, and every
// subscriber's return. The returns come in different orders, because a ring on
// its own is only quick to give up its oldest entry:
//
//   in_order  every subscriber returns the oldest buffer
//   batches   each subscriber in turn returns its 8 oldest, as Publisher
//             collects them (Traits::kReapBatch)
//   random    subscribers return any buffer
//   slow      slot 0 keeps its whole grant for good, the others are in order
//   loans     as in_order, but the application publishes its loans newest first
//   crash     slot 0 fills its grant and dies: drop_slot(), per buffer taken back
//
// Runs alternate between the ledgers; the median and the fastest are printed,
// one line of key=value pairs per measurement.
#include <pthread.h>
#include <sched.h>
#include <time.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

#include "zc/direct/communication/buffer_ledger.hpp"
#include "zc/direct/communication/buffer_ledger_v2.hpp"

namespace {

using zc::bit;
using zc::kNone;
using zc::Mask;

int g_cpu  = 5;
int g_reps = 101;

std::uint64_t now_ns() {
  timespec ts{};
  ::clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ull +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

[[noreturn]] void fail(const char *what) {
  std::fprintf(stderr, "bench_ledger: %s\n", what);
  std::exit(1);
}

// The compiler must assume that everything reachable from `p` was read and written.
inline void touch(void *p) {
  asm volatile("" : : "g"(p) : "memory");
}

// The calls Publisher makes, on either ledger.
template <std::size_t kPool, unsigned kWorking> struct V1 {
  static constexpr const char *kName = "v1";
  struct Loan {
    std::uint16_t id  = kNone;
    std::uint32_t gen = 0;
  };
  zc::direct::BufferLedger<kPool, kWorking> l;

  bool lend(Loan &loan) { return !l.working_full() && l.lend(loan.id, loan.gen); }
  bool publish(const Loan &loan, Mask to) {
    if (!l.is_lent(loan.id, loan.gen))
      return false;
    l.unloan(loan.id);
    l.hold(loan.id, to);
    return true;
  }
  void crash(unsigned slot, unsigned held) { l.drop_slot(slot, held); }
};

template <std::size_t kPool, unsigned kWorking> struct V2 {
  static constexpr const char *kName = "v2";
  struct Loan {
    std::uint16_t id = kNone;
  };
  zc::direct::BufferLedgerV2<kPool, kWorking> l;

  bool lend(Loan &loan) { return !l.working_full() && l.lend(loan.id); }
  bool publish(const Loan &loan, Mask to) {
    return l.is_pending(loan.id) && l.publish(loan.id, to);
  }
  void crash(unsigned slot, unsigned) { l.drop_slot(slot); }
};

enum class Order { kInOrder, kBatches, kRandom, kSlow, kLoans, kCrash };

constexpr std::array<const char *, 6> kOrderNames{"in_order", "batches", "random",
                                                  "slow",     "loans",   "crash"};

template <class Ledger, unsigned kSubs, unsigned kGrant, unsigned kWorking>
double run(Order order, const std::vector<std::uint32_t> &dice) {
  constexpr Mask all = (Mask{1} << kSubs) - 1;

  const auto owner = std::make_unique<Ledger>();
  auto      &g     = *owner;
  g.l.fill();

  // What the readers have, oldest first.
  std::vector<std::uint16_t> out;
  out.reserve(2 * kGrant);

  const auto send = [&](Mask to) {
    typename Ledger::Loan loan;
    if (!g.lend(loan) || !g.publish(loan, to))
      fail("no buffer");
    touch(&g);
    return loan.id;
  };
  const auto take_back = [&](std::uint16_t id, Mask from) {
    for (Mask m = from; m != 0; m &= m - 1)
      g.l.drop_holder(id, static_cast<unsigned>(__builtin_ctz(m)));
    touch(&g);
  };

  const std::size_t samples = dice.size();
  std::uint64_t     t0      = 0;

  switch (order) {
  case Order::kInOrder:
  case Order::kSlow: {
    Mask to = all;
    if (order == Order::kSlow) {
      for (unsigned i = 0; i < kGrant; ++i)
        send(bit(0));
      to = all & ~bit(0);
    }
    std::array<std::uint16_t, kGrant> held{};
    for (unsigned i = 0; i + 1 < kGrant; ++i)
      held[i] = send(to);
    std::size_t at = kGrant - 1; // the free place; the oldest follows it
    t0             = now_ns();
    for (std::size_t i = 0; i < samples; ++i) {
      held[at] = send(to);
      at       = at + 1 == kGrant ? 0 : at + 1;
      take_back(held[at], to);
    }
    break;
  }
  case Order::kRandom: {
    std::array<std::uint16_t, kGrant> held{};
    for (auto &h : held)
      h = send(all);
    t0 = now_ns();
    for (std::size_t i = 0; i < samples; ++i) {
      std::uint16_t &h = held[dice[i] % kGrant];
      take_back(h, all);
      h = send(all);
    }
    break;
  }
  case Order::kBatches: {
    constexpr unsigned                 kBatch = kGrant < 8 ? kGrant : 8;
    std::array<std::uint16_t, kGrant>  held{};
    for (auto &h : held)
      h = send(all);
    std::size_t at = 0;
    t0             = now_ns();
    for (std::size_t i = 0; i < samples; i += kBatch) {
      for (unsigned c = 0; c < kSubs; ++c)
        for (unsigned k = 0; k < kBatch; ++k)
          g.l.drop_holder(held[(at + k) % kGrant], c);
      touch(&g);
      for (unsigned k = 0; k < kBatch; ++k)
        held[(at + k) % kGrant] = send(all);
      at = (at + kBatch) % kGrant;
    }
    break;
  }
  case Order::kLoans: {
    std::array<typename Ledger::Loan, kWorking> loans{};
    t0 = now_ns();
    for (std::size_t i = 0; i < samples; i += kWorking) {
      for (auto &loan : loans)
        if (!g.lend(loan))
          fail("no buffer");
      touch(&g);
      for (std::size_t k = kWorking; k-- != 0;)
        if (!g.publish(loans[k], all))
          fail("not a loan");
      touch(&g);
      for (std::size_t k = kWorking; k-- != 0;)
        take_back(loans[k].id, all);
    }
    break;
  }
  case Order::kCrash: {
    std::uint64_t in_crash = 0, clock = ~0ull;
    for (int i = 0; i < 1000; ++i) { // what reading the clock costs
      const std::uint64_t a = now_ns();
      clock                 = std::min(clock, now_ns() - a);
    }
    const std::size_t rounds = samples / kGrant / 4;
    for (std::size_t i = 0; i < rounds; ++i) {
      for (unsigned k = 0; k < kGrant; ++k)
        send(bit(0));
      const std::uint64_t a = now_ns();
      g.crash(0, kGrant);
      touch(&g);
      in_crash += now_ns() - a - clock;
    }
    return static_cast<double>(in_crash) / static_cast<double>(rounds * kGrant);
  }
  }

  return static_cast<double>(now_ns() - t0) / static_cast<double>(samples);
}

template <unsigned kSubs, unsigned kGrant, unsigned kWorking> void compare() {
  constexpr std::size_t kPool = kSubs * kGrant + kWorking;
  using A                     = V1<kPool, kWorking>;
  using B                     = V2<kPool, kWorking>;

  std::vector<std::uint32_t> dice(40960);
  std::uint32_t              x = 2463534242u;
  for (auto &d : dice) {
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    d = x >> 8;
  }

  for (std::size_t o = 0; o < kOrderNames.size(); ++o) {
    const auto order = static_cast<Order>(o);
    if ((order == Order::kSlow && kSubs == 1) || (order == Order::kLoans && kWorking == 1))
      continue;

    std::vector<double> a, b;
    for (int r = -2; r < g_reps; ++r) { // two runs to warm up
      const double first  = run<A, kSubs, kGrant, kWorking>(order, dice);
      const double second = run<B, kSubs, kGrant, kWorking>(order, dice);
      if (r >= 0)
        a.push_back(first), b.push_back(second);
    }
    const auto print = [&](const char *name, std::vector<double> &v) {
      std::sort(v.begin(), v.end());
      std::printf("bench=ledger order=%-8s subs=%u grant=%-2u working=%u pool=%-3zu ledger=%s "
                  "ns_median=%6.1f ns_min=%6.1f\n",
                  kOrderNames[o], kSubs, kGrant, kWorking, kPool, name, v[v.size() / 2], v[0]);
    };
    print(A::kName, a);
    print(B::kName, b);
  }
}

} // namespace

int main(int argc, char **argv) {
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a == "--cpu" && i + 1 < argc)
      g_cpu = std::atoi(argv[++i]);
    else if (a == "--reps" && i + 1 < argc)
      g_reps = std::max(1, std::atoi(argv[++i]));
    else {
      std::fprintf(stderr, "usage: bench_ledger [--cpu 5] [--reps 101]\n");
      return 2;
    }
  }

  cpu_set_t cs;
  CPU_ZERO(&cs);
  CPU_SET(g_cpu, &cs);
  if (::pthread_setaffinity_np(::pthread_self(), sizeof cs, &cs) != 0)
    fail("bad --cpu");

  compare<1, 32, 1>(); // bench_direct
  compare<3, 4, 1>();  // the examples
  compare<4, 8, 4>();  // several loans at once
  compare<8, 32, 2>(); // a large pool
  return 0;
}
