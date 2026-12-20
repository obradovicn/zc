// The two halves of a channel ring, against a peer that writes garbage.
#include <memory>

#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

namespace {

constexpr std::uint16_t N = 8;

struct Memory {
  zc::virtio::Desc     desc[N];
  zc::virtio::Avail<N> avail;
  zc::virtio::Used<N>  used;
};

struct Pair {
  std::unique_ptr<Memory> m = std::make_unique<Memory>();
  TxRing<N>               tx;
  RxRing<N>               rx;
  Pair() {
    tx.reset(m->desc, &m->avail);
    rx.reset(m->desc, &m->avail, &m->used);
    tx.attach(&m->used);
  }
};

// Takes back everything returned so far; `last` is the last entry.
TxRing<N>::Reap reap(TxRing<N> &tx, TxRing<N>::Returned &last) {
  return tx.reap([&](const TxRing<N>::Returned &r) { last = r; });
}

} // namespace

ZT_TEST(ring_round_trip_carries_descriptor_and_cookie) {
  Pair p;

  const std::uint16_t d = p.tx.prepare(128, 40, 7);
  p.tx.expose(d);

  RxRing<N>::Taken t;
  ZT_CHECK(p.rx.take(t) && t.id == d && t.desc.addr == 128 && t.desc.len == 40);
  ZT_CHECK(p.rx.give_back(t.id, 40));

  TxRing<N>::Returned r;
  ZT_CHECK(reap(p.tx, r) == TxRing<N>::Reap::kOk && r.cookie == 7 && r.len == 40);

  ZT_CHECK(p.tx.in_flight() == 0 && p.rx.in_flight() == 0);
}

ZT_TEST(ring_subscriber_side_refuses_a_flooded_avail_index_at_once) {
  Pair p;
  p.tx.expose(p.tx.prepare(0, 8, 0));
  p.m->avail.idx.fetch_add(40000); // a peer claims 40001 posted descriptors

  RxRing<N>::Taken t;
  ZT_CHECK(!p.rx.take(t) && p.rx.broken()); // one call, no walk over stale entries
  ZT_CHECK(!p.rx.take(t));                  // and it stays closed
}

ZT_TEST(ring_subscriber_side_refuses_a_descriptor_handed_out_twice) {
  Pair p;

  const std::uint16_t d = p.tx.prepare(0, 8, 0);
  p.tx.expose(d);

  p.m->avail.ring[1] = d; // the same id again
  p.m->avail.idx.store(2);

  RxRing<N>::Taken t;
  ZT_CHECK(p.rx.take(t));
  ZT_CHECK(!p.rx.take(t) && p.rx.broken());
}

ZT_TEST(ring_subscriber_side_drops_double_and_foreign_releases) {
  Pair p;
  p.tx.expose(p.tx.prepare(0, 8, 0));

  RxRing<N>::Taken t;
  ZT_CHECK(p.rx.take(t));
  ZT_CHECK(p.rx.give_back(t.id, 8));

  ZT_CHECK(!p.rx.give_back(t.id, 8)); // second release of the same descriptor
  ZT_CHECK(!p.rx.give_back(5, 8));    // never taken
  ZT_CHECK(!p.rx.give_back(99, 8));   // out of range
  ZT_CHECK(p.rx.refused() == 3);

  TxRing<N>::Returned r;
  ZT_CHECK(reap(p.tx, r) == TxRing<N>::Reap::kOk);
  ZT_CHECK(reap(p.tx, r) == TxRing<N>::Reap::kEmpty); // nothing forged reached the publisher
}

ZT_TEST(ring_publisher_side_refuses_impossible_returns) {
  Pair p;
  p.tx.expose(p.tx.prepare(0, 8, 0));

  p.m->used.idx.store(5); // five returns for one descriptor in flight

  TxRing<N>::Returned r;
  ZT_CHECK(reap(p.tx, r) == TxRing<N>::Reap::kCorrupt);

  Pair q;
  q.tx.expose(q.tx.prepare(0, 8, 0));

  q.m->used.ring[0] = zc::virtio::UsedElem{6, 0, 8}; // a descriptor never handed out
  q.m->used.idx.store(1);
  ZT_CHECK(reap(q.tx, r) == TxRing<N>::Reap::kCorrupt);
}

ZT_TEST(ring_prepared_descriptors_can_be_revoked_and_adopted) {
  Pair p;

  const std::uint16_t a = p.tx.prepare(0, 8, 11);
  const std::uint16_t b = p.tx.prepare(64, 8, 12);

  ZT_CHECK(p.tx.revoke(a) == 11 && p.tx.in_flight() == 1);

  RxRing<N>::Taken t;
  ZT_CHECK(p.rx.adopt(b, t) && t.desc.addr == 64); // handed over through a mailbox
  ZT_CHECK(!p.rx.adopt(b, t) && p.rx.broken());    // never twice
}

ZT_TEST(ring_halves_never_write_the_other_halfs_memory) {
  // Each half gets the other's part as const: this is a compile-time property.
  static_assert(
      std::is_same_v<decltype(&RxRing<N>::reset),
                     void (RxRing<N>::*)(const zc::virtio::Desc *, const zc::virtio::Avail<N> *,
                                         zc::virtio::Used<N> *) noexcept>);
  static_assert(std::is_same_v<decltype(&TxRing<N>::attach),
                               void (TxRing<N>::*)(const zc::virtio::Used<N> *) noexcept>);
  ZT_CHECK(true);
}
