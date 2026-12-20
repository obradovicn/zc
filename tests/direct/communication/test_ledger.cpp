// The buffer ledger on its own: every buffer is free, loaned or held, never two at once.
#include <array>

#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;
using zc::bit;
using zc::kNone;

namespace {

using Ledger = BufferLedger<4, 2>;

bool consistent(const Ledger &l, std::array<unsigned, 3> &per) {
  per = {};
  return l.audit(per);
}

} // namespace

ZT_TEST(ledger_starts_with_every_buffer_free) {
  Ledger l;
  l.fill();

  std::array<unsigned, 3> per;
  ZT_CHECK(l.free_count() == 4 && l.loans_out() == 0 && !l.working_full());
  ZT_CHECK(consistent(l, per));
}

ZT_TEST(ledger_lends_in_fifo_order_up_to_the_working_limit) {
  Ledger l;
  l.fill();

  std::uint16_t a = kNone, b = kNone;
  std::uint32_t ga = 0, gb = 0;

  ZT_CHECK(l.lend(a, ga) && l.lend(b, gb));
  ZT_CHECK(a == 0 && b == 1 && ga == 1 && gb == 1);
  ZT_CHECK(l.working_full() && l.loans_out() == 2 && l.free_count() == 2);

  std::array<unsigned, 3> per;
  ZT_CHECK(consistent(l, per));
}

ZT_TEST(ledger_rejects_a_stale_generation_after_the_buffer_came_back) {
  Ledger l;
  l.fill();

  std::uint16_t id = kNone;
  std::uint32_t g1 = 0;
  ZT_CHECK(l.lend(id, g1) && l.is_lent(id, g1));

  l.return_loan(id, g1);
  ZT_CHECK(!l.is_lent(id, g1));

  l.return_loan(id, g1); // a second return changes nothing
  ZT_CHECK(l.loans_out() == 0 && l.free_count() == 4);

  std::array<unsigned, 3> per;
  ZT_CHECK(consistent(l, per));
}

ZT_TEST(ledger_frees_a_buffer_only_when_its_last_holder_lets_go) {
  Ledger l;
  l.fill();

  std::uint16_t id = kNone;
  std::uint32_t g  = 0;
  ZT_CHECK(l.lend(id, g));

  l.unloan(id);
  l.hold(id, bit(0) | bit(2));
  ZT_CHECK(l.free_count() == 3 && l.loans_out() == 0);

  std::array<unsigned, 3> per;
  ZT_CHECK(consistent(l, per) && per[0] == 1 && per[1] == 0 && per[2] == 1);

  l.drop_holder(id, 0);
  ZT_CHECK(l.free_count() == 3);

  l.drop_holder(id, 2);
  ZT_CHECK(l.free_count() == 4);
  ZT_CHECK(consistent(l, per));
}

ZT_TEST(ledger_published_to_nobody_is_free_at_once) {
  Ledger l;
  l.fill();

  std::uint16_t id = kNone;
  std::uint32_t g  = 0;
  ZT_CHECK(l.lend(id, g));

  l.unloan(id);
  l.hold(id, 0);
  ZT_CHECK(l.free_count() == 4);
}

ZT_TEST(ledger_takes_back_everything_a_channel_held_and_stops_counting_at_zero) {
  Ledger l;
  l.fill();

  for (int i = 0; i < 2; ++i) {
    std::uint16_t id = kNone;
    std::uint32_t g  = 0;
    ZT_CHECK(l.lend(id, g));
    l.unloan(id);
    l.hold(id, bit(1) | (i == 0 ? bit(0) : 0));
  }

  unsigned held = 2;
  l.drop_channel(1, held);
  ZT_CHECK(held == 0);
  ZT_CHECK(l.free_count() == 3); // buffer 0 is still held by channel 0

  std::array<unsigned, 3> per;
  ZT_CHECK(consistent(l, per) && per[0] == 1 && per[1] == 0);
}
