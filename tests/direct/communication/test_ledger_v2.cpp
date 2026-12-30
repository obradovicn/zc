// The three-ring ledger: the ring a buffer is in is its state. Alone, and in step with v1.
#include <algorithm>
#include <array>
#include <cstdint>
#include <random>
#include <utility>
#include <vector>

#include "testing.hpp"
#include "zc/core/index_ring.hpp"
#include "zc/direct/communication/buffer_ledger.hpp"
#include "zc/direct/communication/buffer_ledger_v2.hpp"

using zc::bit;
using zc::IndexRing;
using zc::kNone;
using zc::Mask;
using zc::direct::BufferLedger;
using zc::direct::BufferLedgerV2;

namespace {

using Ledger = BufferLedgerV2<4, 2>;
using Slots  = std::array<unsigned, 3>;

template <class L> L filled() {
  L l;
  l.fill();
  return l;
}

template <class L> std::uint16_t lend(L &l) {
  std::uint16_t id = kNone;
  ZT_CHECK(l.lend(id));
  return id;
}

template <class L> std::uint16_t send(L &l, Mask holders) {
  const std::uint16_t id = lend(l);
  ZT_CHECK(l.publish(id, holders));
  return id;
}

bool consistent(const Ledger &l, Slots per_slot = {}) {
  Slots per{};
  return l.audit(per) && per == per_slot;
}

} // namespace

ZT_TEST(ledger_v2_starts_with_every_buffer_free) {
  const Ledger l = filled<Ledger>();
  ZT_CHECK(l.free_count() == 4 && l.pending_count() == 0 && l.loaned_count() == 0);
  ZT_CHECK(!l.working_full() && l.oldest_loaned() == kNone && consistent(l));
}

ZT_TEST(ledger_v2_audit_notices_a_missing_buffer) {
  const Ledger l; // never filled
  ZT_CHECK(!consistent(l));
}

ZT_TEST(ledger_v2_lends_the_oldest_free_buffer_up_to_the_working_limit) {
  Ledger l = filled<Ledger>();
  ZT_CHECK(lend(l) == 0 && lend(l) == 1 && l.working_full());

  std::uint16_t id = kNone;
  ZT_CHECK(!l.lend(id) && id == kNone); // refused, and nothing is lost
  ZT_CHECK(l.free_count() == 2 && l.pending_count() == 2 && consistent(l));
}

ZT_TEST(ledger_v2_lends_nothing_when_no_buffer_is_free) {
  Ledger l = filled<Ledger>();
  for (int i = 0; i < 4; ++i)
    send(l, bit(0));

  std::uint16_t id = kNone;
  ZT_CHECK(!l.lend(id) && l.pending_count() == 0 && consistent(l, {4, 0, 0}));
}

ZT_TEST(ledger_v2_loans_end_in_any_order) {
  auto                l = filled<BufferLedgerV2<4, 3>>();
  const std::uint16_t a = lend(l), b = lend(l), c = lend(l);

  ZT_CHECK(l.publish(b, bit(0))); // from the middle
  ZT_CHECK(!l.is_pending(b) && l.is_pending(a) && l.is_pending(c));
  ZT_CHECK(l.cancel(c) && l.publish(a, bit(1)));
  ZT_CHECK(l.pending_count() == 0 && l.loaned_count() == 2 && l.free_count() == 2);

  Slots per{};
  ZT_CHECK(l.audit(per) && per == (Slots{1, 1, 0}));
}

ZT_TEST(ledger_v2_refuses_a_buffer_that_is_not_pending) {
  Ledger              l  = filled<Ledger>();
  const std::uint16_t id = lend(l);

  ZT_CHECK(l.cancel(id) && !l.cancel(id) && !l.publish(id, bit(0))); // free
  ZT_CHECK(l.free_count() == 4 && consistent(l));

  const std::uint16_t out = send(l, bit(0));
  ZT_CHECK(!l.cancel(out) && !l.publish(out, bit(1))); // loaned
  ZT_CHECK(!l.cancel(kNone) && !l.is_pending(kNone));  // no buffer at all
  ZT_CHECK(consistent(l, {1, 0, 0}));
}

// What v2 gives up: BufferLedger refuses the old loan here, by its generation.
ZT_TEST(ledger_v2_cannot_tell_an_old_loan_from_a_new_one_of_the_same_buffer) {
  auto                l   = filled<BufferLedgerV2<1, 1>>();
  const std::uint16_t old = lend(l);
  ZT_CHECK(l.cancel(old) && lend(l) == old);
  ZT_CHECK(l.is_pending(old));

  auto          v1 = filled<BufferLedger<1, 1>>();
  std::uint16_t id = kNone;
  std::uint32_t g1 = 0, g2 = 0;
  ZT_CHECK(v1.lend(id, g1));
  v1.return_loan(id, g1);
  ZT_CHECK(v1.lend(id, g2) && v1.is_lent(id, g2) && !v1.is_lent(id, g1));
}

ZT_TEST(ledger_v2_published_to_nobody_is_free_at_once) {
  Ledger l = filled<Ledger>();
  send(l, 0);
  ZT_CHECK(l.free_count() == 4 && l.loaned_count() == 0 && consistent(l));
}

ZT_TEST(ledger_v2_frees_a_buffer_once_when_its_last_reader_lets_go) {
  Ledger              l  = filled<Ledger>();
  const std::uint16_t id = send(l, bit(0) | bit(2));
  ZT_CHECK(consistent(l, {1, 0, 1}));

  l.drop_holder(id, 0);
  l.drop_holder(id, 0); // again: not its any more
  l.drop_holder(id, 1); // never had it
  ZT_CHECK(l.free_count() == 3 && consistent(l, {0, 0, 1}));

  l.drop_holder(id, 2);
  l.drop_holder(id, 2); // already free: not freed twice
  ZT_CHECK(l.free_count() == 4 && consistent(l));
}

ZT_TEST(ledger_v2_loaned_ring_stays_in_order_of_age) {
  Ledger              l = filled<Ledger>();
  const std::uint16_t a = send(l, bit(0)), b = send(l, bit(0)), c = send(l, bit(0));

  l.drop_holder(b, 0); // from the middle
  ZT_CHECK(l.oldest_loaned() == a);
  l.drop_holder(a, 0);
  ZT_CHECK(l.oldest_loaned() == c && consistent(l, {1, 0, 0}));
}

ZT_TEST(ledger_v2_takes_back_everything_a_slot_held_oldest_first) {
  Ledger              l = filled<Ledger>();
  const std::uint16_t a = send(l, bit(1)), b = send(l, bit(0) | bit(1)), c = send(l, bit(1));

  l.drop_slot(1);
  ZT_CHECK(l.loaned_count() == 1 && l.oldest_loaned() == b && consistent(l, {1, 0, 0}));
  ZT_CHECK(lend(l) == 3 && send(l, 0) == a && lend(l) == c); // 3 was free all along
}

ZT_TEST(ledger_v2_keeps_the_last_published_buffers_until_newer_ones_push_them_out) {
  Ledger              l = filled<Ledger>();
  const std::uint16_t a = lend(l);
  ZT_CHECK(l.publish_and_keep(a, 0, 2)); // nobody reads it, and still it is not free
  ZT_CHECK(l.free_count() == 3 && l.loaned_count() == 1 && l.kept_count() == 1 && consistent(l));

  const std::uint16_t b = lend(l);
  ZT_CHECK(l.publish_and_keep(b, bit(0), 2));
  l.drop_holder(b, 0); // read, but kept
  ZT_CHECK(l.oldest_kept() == a && l.kept_after(a) == b && l.newest_kept() == b);
  ZT_CHECK(l.free_count() == 2 && consistent(l));

  ZT_CHECK(l.add_holder(a, 1)); // a later subscriber gets the oldest
  const std::uint16_t c = lend(l);
  ZT_CHECK(l.publish_and_keep(c, 0, 2)); // pushes out a, which slot 1 still reads
  ZT_CHECK(l.oldest_kept() == b && l.free_count() == 1 && consistent(l, {0, 1, 0}));
  l.drop_holder(a, 1);
  ZT_CHECK(l.free_count() == 2 && l.kept_count() == 2 && consistent(l));

  ZT_CHECK(!l.add_holder(a, 0) && !l.publish_and_keep(a, 0, 2)); // free: neither
  ZT_CHECK(consistent(l));
}

// Why the loaned ring gives up buffers from its middle. Moving only its front
// would be simpler still, but then one stuck subscriber stops the publisher,
// which the pool size (Traits::kIsolationMinimum) promises cannot happen.
ZT_TEST(ledger_v2_a_stuck_reader_does_not_stop_the_others) {
  constexpr unsigned kGrant = 2, kPool = 2 * kGrant + 1;

  // Slot 0 never returns its first buffer; slot 1 returns each one at once.
  auto l = filled<BufferLedgerV2<kPool, 1>>();
  send(l, bit(0));
  int sent = 0;
  while (sent < 1000 && l.free_count() != 0) {
    l.drop_holder(send(l, bit(1)), 1);
    ++sent;
  }
  ZT_CHECK(sent == 1000);

  // The same, when a buffer becomes free only at the front of `loaned`.
  IndexRing<kPool>        free, loaned;
  std::array<Mask, kPool> readers{};
  for (std::uint16_t b = 0; b < kPool; ++b)
    free.push_back(b);
  std::uint16_t b = kNone;
  free.pop_front(b);
  loaned.push_back(b);
  readers[b]       = bit(0);
  int sent_at_most = 0;
  while (sent_at_most < 1000 && free.pop_front(b)) {
    loaned.push_back(b); // slot 1 read it and returned it: readers[b] == 0
    while (!loaned.empty() && readers[loaned.front()] == 0) {
      loaned.pop_front(b);
      free.push_back(b);
    }
    ++sent_at_most;
  }
  ZT_CHECK(sent_at_most == kPool - 1); // stuck behind slot 0's buffer
}

namespace {

// Both ledgers through the same random calls: the same buffers, in the same
// order. No crashes here: drop_slot() frees in a different order (v1: by
// number, v2: by age). with_crashes() covers them.
template <std::size_t kPool, unsigned kWorking, unsigned kSlots>
void in_step(unsigned seed, int steps) {
  struct Loan {
    std::uint16_t id;
    std::uint32_t gen;
  };
  auto              v1 = filled<BufferLedger<kPool, kWorking>>();
  auto              v2 = filled<BufferLedgerV2<kPool, kWorking>>();
  std::mt19937      rng(seed);
  std::vector<Loan> loans;
  std::vector<std::pair<std::uint16_t, unsigned>> held; // buffer, slot
  int                                             differences = 0;

  const auto below = [&](std::size_t n) { return static_cast<std::size_t>(rng() % n); };
  const auto pick  = [&](auto &from) {
    const auto at = from.begin() + static_cast<std::ptrdiff_t>(below(from.size()));
    const auto v  = *at;
    from.erase(at);
    return v;
  };

  for (int i = 0; i < steps; ++i) {
    switch (below(5)) {
    case 0:
    case 1: { // lend
      differences += v1.working_full() != v2.working_full();
      std::uint16_t a = kNone, b = kNone;
      std::uint32_t gen = 0;
      const bool    ok  = !v1.working_full() && v1.lend(a, gen);
      differences += ok != v2.lend(b) || a != b;
      if (ok)
        loans.push_back({a, gen});
      break;
    }
    case 2: // publish or cancel any loan
      if (!loans.empty()) {
        const Loan l = pick(loans);
        differences += !v2.is_pending(l.id);
        if (below(8) == 0) {
          v1.return_loan(l.id, l.gen);
          differences += !v2.cancel(l.id);
        } else {
          const Mask to = static_cast<Mask>(below(std::size_t{1} << kSlots));
          v1.unloan(l.id);
          v1.hold(l.id, to);
          differences += !v2.publish(l.id, to);
          for (unsigned c = 0; c < kSlots; ++c)
            if ((to & bit(c)) != 0)
              held.push_back({l.id, c});
        }
      }
      break;
    default: // any reader returns any buffer
      if (!held.empty()) {
        const auto h = pick(held);
        v1.drop_holder(h.first, h.second);
        v2.drop_holder(h.first, h.second);
      }
    }

    std::array<unsigned, kSlots> per1{}, per2{};
    differences += !v1.audit(per1) || !v2.audit(per2) || per1 != per2;
    differences += v1.free_count() != v2.free_count() || v1.loans_out() != v2.pending_count();
  }
  ZT_CHECK(differences == 0);
}

// Random calls including crashes, against a plain list of who holds what.
template <std::size_t kPool, unsigned kWorking, unsigned kSlots>
void with_crashes(unsigned seed, int steps) {
  auto                       l = filled<BufferLedgerV2<kPool, kWorking>>();
  std::mt19937               rng(seed);
  std::array<Mask, kPool>    readers{};
  std::vector<std::uint16_t> pending, kept; // the last three published with a history
  int                        wrong = 0;

  for (int i = 0; i < steps; ++i) {
    const auto     b = static_cast<std::uint16_t>(rng() % kPool);
    const unsigned c = static_cast<unsigned>(rng() % kSlots);
    const auto     in_history = [&](std::uint16_t id) {
      return std::find(kept.begin(), kept.end(), id) != kept.end();
    };
    switch (rng() % 10) {
    case 8: { // another reader, for any buffer
      const bool out = readers[b] != 0 || in_history(b);
      wrong += l.add_holder(b, c) != out;
      readers[b] |= out ? bit(c) : 0;
      break;
    }
    case 9: // publish the oldest loan, and keep it
      if (!pending.empty()) {
        const std::uint16_t id = pending.front();
        const Mask          to = static_cast<Mask>(rng() % (1u << kSlots));
        wrong += !l.publish_and_keep(id, to, 3);
        pending.erase(pending.begin());
        readers[id] = to;
        kept.push_back(id);
        if (kept.size() > 3)
          kept.erase(kept.begin());
      }
      break;
    case 0: // a crash
      l.drop_slot(c);
      for (Mask &m : readers)
        m &= ~bit(c);
      break;
    case 1:
    case 2:
    case 3: { // any buffer, any slot, held or not
      l.drop_holder(b, c);
      readers[b] &= ~bit(c);
      break;
    }
    case 4: { // any buffer, on loan or not
      const auto at   = std::find(pending.begin(), pending.end(), b);
      const bool mine = at != pending.end();
      const Mask to   = static_cast<Mask>(rng() % (1u << kSlots));
      wrong += l.publish(b, to) != mine;
      if (mine) {
        pending.erase(at);
        readers[b] = to;
      }
      break;
    }
    default: {
      std::uint16_t id = kNone;
      if (l.lend(id)) {
        wrong += readers[id] != 0 || in_history(id) || pending.size() >= kWorking;
        pending.push_back(id);
      } else if (!pending.empty()) { // make room, oldest first
        wrong += !l.publish(pending.front(), bit(c));
        readers[pending.front()] = bit(c);
        pending.erase(pending.begin());
      }
    }
    }

    std::array<unsigned, kSlots> per{}, expected{};
    std::size_t                  loaned = 0;
    for (std::size_t r = 0; r < kPool; ++r) {
      const Mask m = readers[r];
      loaned += m != 0 || in_history(static_cast<std::uint16_t>(r));
      for (unsigned s = 0; s < kSlots; ++s)
        expected[s] += (m & bit(s)) != 0;
    }
    wrong += !l.audit(per) || per != expected || l.loaned_count() != loaned ||
             l.pending_count() != pending.size() || l.kept_count() != kept.size() ||
             l.oldest_kept() != (kept.empty() ? kNone : kept.front());
  }
  ZT_CHECK(wrong == 0);
}

} // namespace

ZT_TEST(ledger_v2_and_v1_hand_out_the_same_buffers) {
  for (unsigned seed = 1; seed <= 5; ++seed) {
    in_step<5, 1, 2>(seed, 20000);
    in_step<11, 2, 3>(seed, 20000);
    in_step<36, 4, 4>(seed, 20000);
    in_step<6, 3, 3>(seed, 20000); // overcommitted: runs dry often
  }
}

ZT_TEST(ledger_v2_survives_random_calls_and_crashes) {
  for (unsigned seed = 1; seed <= 5; ++seed) {
    with_crashes<5, 1, 2>(seed, 20000);
    with_crashes<11, 2, 3>(seed, 20000);
    with_crashes<36, 4, 4>(seed, 20000);
  }
}
