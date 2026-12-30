// The linked index ring: a FIFO like IndexRing, that also gives up any index.
#include <algorithm>
#include <cstdint>
#include <deque>
#include <random>

#include "testing.hpp"
#include "zc/core/index_ring.hpp"
#include "zc/core/index_ring_v2.hpp"

using zc::IndexRing;
using zc::IndexRingV2;
using zc::kNone;

namespace {

// The ring from front to back, by its links.
template <class Ring> std::deque<std::uint16_t> content(const Ring &r) {
  std::deque<std::uint16_t> all;
  for (std::uint16_t v = r.empty() ? kNone : r.front(); v != kNone && all.size() <= r.size();
       v               = r.after(v))
    all.push_back(v);
  return all;
}

using Content = std::deque<std::uint16_t>;

} // namespace

ZT_TEST(index_ring_v2_is_a_fifo) {
  IndexRingV2<4> r;
  std::uint16_t  v = kNone;
  ZT_CHECK(r.empty() && !r.pop_front(v) && v == kNone);

  ZT_CHECK(r.push_back(3) && r.push_back(0) && r.push_back(2) && r.push_back(1));
  ZT_CHECK(r.full() && r.size() == 4 && content(r) == (Content{3, 0, 2, 1}));
  ZT_CHECK(r.pop_front(v) && v == 3 && r.pop_front(v) && v == 0);
  ZT_CHECK(r.push_back(3) && content(r) == (Content{2, 1, 3}));
}

ZT_TEST(index_ring_v2_removes_front_middle_and_back) {
  IndexRingV2<8> r;
  for (std::uint16_t v = 0; v < 6; ++v)
    ZT_CHECK(r.push_back(v));

  ZT_CHECK(r.remove(3) && content(r) == (Content{0, 1, 2, 4, 5}));
  ZT_CHECK(r.remove(0) && content(r) == (Content{1, 2, 4, 5}));
  ZT_CHECK(r.remove(5) && content(r) == (Content{1, 2, 4}));
  ZT_CHECK(!r.contains(3) && r.contains(4) && r.size() == 3);

  ZT_CHECK(r.push_back(3) && content(r) == (Content{1, 2, 4, 3})); // back in, as the newest
  ZT_CHECK(r.remove(1) && r.remove(2) && r.remove(4) && r.remove(3) && r.empty());
  ZT_CHECK(r.push_back(7) && r.front() == 7 && r.back() == 7);
  ZT_CHECK(r.push_back(2) && r.front() == 7 && r.back() == 2);
}

ZT_TEST(index_ring_v2_refuses_what_does_not_fit) {
  IndexRingV2<4, 2> r; // indices 0 to 3, two at a time
  ZT_CHECK(r.push_back(1) && !r.push_back(1)); // twice
  ZT_CHECK(!r.push_back(4) && !r.push_back(kNone));
  ZT_CHECK(!r.remove(0) && !r.remove(4) && !r.remove(kNone) && !r.contains(4));
  ZT_CHECK(r.push_back(3) && r.full() && !r.push_back(0)); // full
  ZT_CHECK(content(r) == (Content{1, 3}));

  r.clear();
  ZT_CHECK(r.empty() && !r.contains(1) && r.push_back(1) && content(r) == (Content{1}));
}

// One index stays in front for good while the others come and go behind it.
ZT_TEST(index_ring_v2_does_not_wear_out_behind_an_old_index) {
  IndexRingV2<3> r;
  ZT_CHECK(r.push_back(0));
  bool ok = true;
  for (int i = 0; i < 100000; ++i)
    ok = ok && r.push_back(1) && r.push_back(2) && r.remove(1) && r.remove(2);
  ZT_CHECK(ok && content(r) == (Content{0}));
}

ZT_TEST(index_ring_v2_matches_a_plain_list_under_random_calls) {
  for (unsigned seed = 1; seed <= 5; ++seed) {
    IndexRingV2<16, 12> r;
    Content             list;
    std::mt19937        rng(seed);
    int                 wrong = 0;

    for (int i = 0; i < 50000; ++i) {
      const auto v   = static_cast<std::uint16_t>(rng() % 18); // 16 and 17 are out of range
      const auto at  = std::find(list.begin(), list.end(), v);
      const bool in  = at != list.end();
      wrong         += r.contains(v) != in;
      switch (rng() % 5) {
      case 0:
      case 1: {
        const bool fits = !in && v < 16 && list.size() < 12;
        wrong += r.push_back(v) != fits;
        if (fits)
          list.push_back(v);
        break;
      }
      case 2:
      case 3:
        wrong += r.remove(v) != in;
        if (in)
          list.erase(at);
        break;
      default: {
        std::uint16_t out = kNone;
        wrong += r.pop_front(out) != !list.empty();
        if (!list.empty()) {
          wrong += out != list.front();
          list.pop_front();
        }
      }
      }
      wrong += content(r) != list || r.size() != list.size();
    }
    ZT_CHECK(wrong == 0);
  }
}

// Without remove() it is IndexRing.
ZT_TEST(index_ring_v2_matches_index_ring) {
  IndexRing<9>   a;
  IndexRingV2<9> b;
  std::mt19937   rng(1);
  int            wrong = 0;
  for (std::uint16_t v = 0; v < 9; ++v)
    wrong += !a.push_back(v) || !b.push_back(v);
  for (int i = 0; i < 50000; ++i) {
    std::uint16_t x = kNone, y = kNone;
    wrong += a.pop_front(x) != b.pop_front(y) || x != y;
    if (rng() % 3 != 0 || a.empty())
      wrong += a.push_back(x) != b.push_back(y);
    wrong += a.size() != b.size() || a.front() != b.front();
  }
  ZT_CHECK(wrong == 0);
}
