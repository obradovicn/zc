// zc::idl with the code zidl generates from tests/idl/spec (deployment "features"): source publishes, peer
// (its integrity) reads in place, guard (above it) takes snapshots. Each Io joins on a thread of its own
// while source serves joins, as two processes would.
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "guard/io.hpp"
#include "peer/io.hpp"
#include "source/io.hpp"
#include "testing.hpp"

namespace {

using namespace std::chrono_literals;
using zc::idl::Verdict;

std::atomic<std::uint64_t> g_now{10'000'000'000};

std::uint64_t test_clock() {
  return g_now.load();
}

zc::idl::Options options(bool same_user = true) {
  static std::atomic<unsigned> n{0};
  zc::idl::Options             o;
  o.topic_prefix = "/t" + std::to_string(::getpid()) + "n" + std::to_string(++n);
  o.same_user    = same_user;
  o.clock        = test_clock;
  o.on_misuse    = zc::direct::OnMisuse::kCount;
  o.timeout      = 2000ms;
  return o;
}

// Constructs a subscribing app's Io while `src` serves joins, then waits until `src` serves every one of
// its subscribers on `writer`.
template <class Io, class Writer>
std::unique_ptr<Io> join(source::Io &src, Writer &writer, unsigned subscribers,
                         const zc::idl::Options &o) {
  std::unique_ptr<Io> io;
  std::atomic<bool>   done{false};
  std::thread         t([&] {
    io   = std::make_unique<Io>(o);
    done = true;
  });
  while (!done) {
    src.collect();
    std::this_thread::sleep_for(1ms);
  }
  t.join();
  for (int i = 0; i < 2000 && __builtin_popcount(writer.publisher().serving()) < int(subscribers);
       ++i) {
    src.collect();
    std::this_thread::sleep_for(1ms);
  }
  return io;
}

// Constructs a subscribing app's Io while `src` serves joins; status_out only attaches them, so that its
// subscribers stay joined and not admitted until status_out loans or collects.
template <class Io> std::unique_ptr<Io> attach_only(source::Io &src, const zc::idl::Options &o) {
  std::unique_ptr<Io> io;
  std::atomic<bool>   done{false};
  std::thread         t([&] {
    io   = std::make_unique<Io>(o);
    done = true;
  });
  while (!done) {
    src.reading_out.collect();
    src.cloud_out.collect();
    src.status_out.server().serve(src.status_out.publisher());
    std::this_thread::sleep_for(1ms);
  }
  t.join();
  return io;
}

// The counts of the statuses a reader takes, until there is none.
template <class Reader> std::vector<std::uint32_t> drain_counts(Reader &reader) {
  std::vector<std::uint32_t> counts;
  while (auto status = reader.take())
    counts.push_back(status->count);
  return counts;
}

void write_reading(source::Io &src, float value, std::uint64_t stamp) {
  auto r = src.reading_out.loan();
  ZT_CHECK(static_cast<bool>(r));
  if (!r)
    return;
  r->stamp = stamp;
  r->value = value;
  r->level = test::Reading::Level::kMid;
  r->flag  = true;
  ZT_CHECK(r->name.assign("front"));
  ZT_CHECK(r->poses.resize(2));
  r->poses.items[0] = test::Pose{1.5f, -2.5f};
  r->poses.items[1] = test::Pose{3.f, 4.f};
  r->gains.clear();
  ZT_CHECK(r->gains.insert(2, 0.25f));
  ZT_CHECK(r->gains.insert(7, 0.75f));
  r->extra.set(-3);
  ZT_CHECK(src.reading_out.publish(std::move(r)).status == zc::direct::PublishStatus::kDelivered);
}

void write_cloud(source::Io &src, std::uint64_t stamp, float shift) {
  auto c = src.cloud_out.loan();
  ZT_CHECK(static_cast<bool>(c));
  if (!c)
    return;
  c->stamp(stamp);
  ZT_CHECK(c->label("roof"));
  auto points = c->points();
  ZT_CHECK(points.resize(10));
  auto x  = points.x();
  auto i  = points.i();
  auto ok = points.ok();
  for (std::size_t k = 0; k < 10; ++k) {
    x[k]  = static_cast<float>(k) + shift;
    i[k]  = 0.5f;
    ok[k] = k % 3 != 0;
  }
  auto w = c->weights();
  w.clear();
  ZT_CHECK(w.insert(5, 0.5f));
  ZT_CHECK(w.insert(9, 1.f));
  ZT_CHECK(!w.insert(8, 0.1f)); // keys ascend
  ZT_CHECK(src.cloud_out.publish(std::move(c)).status == zc::direct::PublishStatus::kDelivered);
}

} // namespace

ZT_TEST(idl_plain_c_reads_in_place_and_as_snapshot) {
  const auto o = options();
  source::Io src(o);
  ZT_CHECK(src.ok());
  auto peer  = join<peer::Io>(src, src.reading_out, 1, o);
  auto guard = join<guard::Io>(src, src.reading_out, 2, o);
  ZT_CHECK(peer->ok() && guard->ok());

  write_reading(src, 42.5f, g_now - 1000);

  auto in = peer->reading_in.take(); // in place: B reads B
  ZT_CHECK(static_cast<bool>(in));
  if (in) {
    ZT_CHECK(in->value == 42.5f && in->level == test::Reading::Level::kMid && in->flag);
    ZT_CHECK(in->name.view() == "front" && in->poses.view().size() == 2 &&
             in->poses.view()[1].y == 4.f);
    ZT_CHECK(in->gains.find(7) == 0.75f && !in->gains.find(3) && in->extra.get() == -3);
  }
  auto copy = guard->reading_copy.take(); // D reads B: a checked private copy
  ZT_CHECK(static_cast<bool>(copy));
  if (copy)
    ZT_CHECK(copy->value == 42.5f && copy->name.view() == "front" && copy->gains.find(2) == 0.25f);
  ZT_CHECK(!guard->reading_copy.subscriber().zero_copy_allowed());
}

ZT_TEST(idl_columns_read_in_place_and_as_partial_snapshot) {
  const auto o = options();
  source::Io src(o);
  auto       peer  = join<peer::Io>(src, src.cloud_out, 1, o);
  auto       guard = join<guard::Io>(src, src.cloud_out, 2, o);

  write_cloud(src, g_now - 1000, 0.25f);

  auto in = peer->cloud_in.take(); // reads stamp, x, ok and label, in place
  ZT_CHECK(static_cast<bool>(in));
  if (in) {
    ZT_CHECK(in->points().size() == 10 && in->points().x()[3] == 3.25f);
    ZT_CHECK(!in->points().ok()[3] && in->points().ok()[4] && in->label() == "roof");
  }
  auto copy = guard->cloud_copy.take(); // the header, x and the weights, copied
  ZT_CHECK(static_cast<bool>(copy));
  if (copy) {
    ZT_CHECK(copy->stamp() == g_now - 1000 && copy->points().size() == 10);
    ZT_CHECK(copy->points().x()[9] == 9.25f);
    ZT_CHECK(copy->weights().size() == 2 && copy->weights().find(9) == 1.f &&
             !copy->weights().find(8));
  }
  ZT_CHECK(guard->cloud_copy.rejected().malformed == 0 && guard->cloud_copy.rejected().range == 0);
}

ZT_TEST(idl_checks_reject_what_breaks_the_model) {
  const auto o = options();
  source::Io src(o);
  auto       peer  = join<peer::Io>(src, src.reading_out, 1, o);
  auto       guard = join<guard::Io>(src, src.reading_out, 2, o);

  write_reading(src, 150.f, g_now - 1000); // value is 0..100
  ZT_CHECK(!peer->reading_in.take() && peer->reading_in.rejected().range == 1);
  ZT_CHECK(!guard->reading_copy.take() && guard->reading_copy.rejected().range == 1);

  write_reading(src, 1.f, g_now - 2'000'000'000); // older than peer's max_age, 1 s
  ZT_CHECK(!peer->reading_in.take() && peer->reading_in.rejected().age == 1);
  ZT_CHECK(static_cast<bool>(guard->reading_copy.take())); // guard does not check the age

  {
    auto r         = src.reading_out.loan(); // a fault in the publisher: a count above the capacity
    r->stamp       = g_now;
    r->value       = 1.f;
    r->level       = test::Reading::Level::kLow;
    r->flag        = false;
    r->name.length = 0;
    r->poses.count = 9;
    r->gains.count = 0;
    r->extra.reset();
    (void)src.reading_out.publish(std::move(r));
  }
  ZT_CHECK(!peer->reading_in.take() && peer->reading_in.rejected().malformed == 1);
  ZT_CHECK(!guard->reading_copy.take() && guard->reading_copy.rejected().malformed == 1);

  {
    auto &raw  = src.reading_out.publisher(); // around the Writer: a sample with a wrong CRC
    auto  loan = raw.loan();
    std::memset(loan.data(), 0, sizeof(test::Reading));
    std::uint32_t wrong = 1;
    std::memcpy(loan.data() + sizeof(test::Reading), &wrong, 4);
    (void)raw.publish(std::move(loan), sizeof(test::Reading) + 4);
  }
  ZT_CHECK(!peer->reading_in.take() && peer->reading_in.rejected().crc == 1);
  ZT_CHECK(
      static_cast<bool>(guard->reading_copy.take())); // all zero: a valid Reading, and no CRC check
}

ZT_TEST(idl_history_reaches_a_late_subscriber) {
  const auto o = options();
  source::Io src(o);
  for (std::uint32_t k = 1; k <= 3; ++k) { // nobody listens yet
    auto s   = src.status_out.loan();
    s->stamp = g_now;
    s->count = k;
    (void)src.status_out.publish(std::move(s));
  }
  auto peer = join<peer::Io>(src, src.status_out, 1, o);
  src.collect(); // gives the new subscriber the last two

  auto first = peer->status_in.take();
  ZT_CHECK(first && first->count == 2);
  first.release();
  auto second = peer->status_in.take();
  ZT_CHECK(second && second->count == 3);
  second.release();
  ZT_CHECK(!peer->status_in.take());
}

ZT_TEST(idl_history_comes_first_for_a_subscriber_admitted_while_it_is_given) {
  const auto o = options();
  source::Io src(o);
  for (std::uint32_t k = 1; k <= 2; ++k) { // kept: the channel's history is 2
    auto s   = src.status_out.loan();
    s->stamp = g_now;
    s->count = k;
    (void)src.status_out.publish(std::move(s));
  }
  auto peer  = attach_only<peer::Io>(src, o);
  auto third = src.status_out.loan(); // admits peer, which gets the history when this is published
  auto guard = attach_only<guard::Io>(src, o); // a loan for peer's history admits guard
  third->stamp = g_now;
  third->count = 3;
  (void)src.status_out.publish(std::move(third));
  src.status_out.collect();

  ZT_CHECK(drain_counts(peer->status_in) == (std::vector<std::uint32_t>{1, 2, 3}));
  ZT_CHECK(drain_counts(guard->status_copy) == (std::vector<std::uint32_t>{1, 2, 3}));
}

ZT_TEST(idl_slot_table_refuses_other_uids) {
  const auto o = options(false); // only uids 61002 and 61003 may join, and this process is neither
  source::Io src(o);
  auto       peer = join<peer::Io>(src, src.reading_out, 0, o);
  ZT_CHECK(!peer->ok() && peer->reading_in.status() == zc::direct::posix::Handshake::kDenied);
  ZT_CHECK(peer->reading_in.error() == "access denied" &&
           peer->error() == "cloud_in: access denied");
}

ZT_TEST(idl_hold_limits_what_a_subscriber_keeps) {
  const auto o = options();
  source::Io src(o);
  auto       peer  = join<peer::Io>(src, src.reading_out, 1, o);
  auto       guard = join<guard::Io>(src, src.reading_out, 2, o);

  write_reading(src, 1.f, g_now);
  auto held = peer->reading_in.take();
  ZT_CHECK(static_cast<bool>(held));
  write_reading(src, 2.f, g_now);
  ZT_CHECK(!peer->reading_in.take()); // hold 1
  held.release();
  auto newest = peer->reading_in.take();
  ZT_CHECK(newest && newest->value == 2.f);

  auto a = guard->reading_copy.take(); // hold 2: two snapshots at once
  write_reading(src, 3.f, g_now);
  auto b = guard->reading_copy.take();
  ZT_CHECK(a && b && a->value == 2.f && b->value == 3.f);
}

ZT_TEST(idl_unconnected_and_placeholder_ends_do_nothing) {
  const auto o = options();
  source::Io src(o);
  ZT_CHECK(src.ok() && !src.spare_out.connected()); // test/spare is not in "features"
  ZT_CHECK(!src.spare_out.loan());
  auto peer = join<peer::Io>(src, src.reading_out, 1, o);
  ZT_CHECK(peer->ok() && !peer->net_in.connected()); // net:test/readings: UDP is a placeholder
  ZT_CHECK(!peer->net_in.take());
}

ZT_TEST(idl_crc32c_and_views_keep_their_bounds) {
  ZT_CHECK(zc::idl::crc32c("123456789", 9) == 0xE306'9283u);

  alignas(64) std::byte         buf[64]{};
  zc::idl::Column<zc::idl::Bit> bits(buf, 16);
  bits[9] = true;
  ZT_CHECK(bits[9] && !bits[8] && std::to_integer<int>(buf[1]) == 2);
  zc::idl::Column<zc::idl::Unorm16> unorm(buf + 8, 2);
  unorm[0] = 2.f; // above 1: stored as 1
  unorm[1] = 0.5f;
  ZT_CHECK(unorm[0] == 1.f && unorm[1] > 0.4999f && unorm[1] < 0.5001f);
  ZT_CHECK(!zc::idl::store_text(buf + 16, 4, "longer") && zc::idl::store_text(buf + 16, 4, "four"));
  ZT_CHECK(zc::idl::load_text(buf + 16, 4) == "four");
  zc::idl::store(buf + 32, std::uint32_t{99}); // a count above the capacity reads as the capacity
  ZT_CHECK(zc::idl::load_count(buf + 32, 8) == 8);
}
