// Sample::seq(): the publisher's number of a sample. It is the same for every subscriber, whenever it
// joined and however it takes samples; what a subscriber missed is a different question (skipped()).
#include <array>
#include <atomic>
#include <deque>
#include <memory>
#include <random>
#include <thread>
#include <vector>

#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

namespace {

using Sub = Subscriber<Small>;

Sub::Options newest() {
  Sub::Options o;
  o.delivery = Delivery::kLatest;
  return o;
}

struct Joined { // a Subscriber cannot move, so this makes it where it stays
  Joined(LocalDomain<Small> &d, unsigned slot, const Sub::Options &o) : sub(d.subscribe(slot, o)) {}
  Sub sub;
};

} // namespace

ZT_TEST(seq_is_the_same_for_a_subscriber_that_joins_late) {
  LocalDomain<Small> d("/test/seq/late");
  auto               pub = d.publisher();
  auto               a   = d.subscribe(0);
  pump(pub, a);
  ZT_CHECK(pub.last_seq() == 0);

  for (std::uint32_t v = 1; v <= 3; ++v) {
    (void)send(pub, v);
    ZT_CHECK(a.take()->seq() == v && pub.last_seq() == v);
  }

  auto b = d.subscribe(1);
  pump(pub, a, b);
  (void)send(pub, 4);
  const auto sa = a.take(), sb = b.take();
  ZT_CHECK(sa && sb && sa->seq() == 4 && sb->seq() == 4);
  ZT_CHECK(sb->skipped() == 0 && b.stats().skipped == 0); // it was not there for 1 to 3
}

ZT_TEST(seq_goes_on_when_a_subscriber_joins_again) {
  LocalDomain<Small> d("/test/seq/again");
  auto               pub = d.publisher();
  for (const auto &options : {Sub::Options{}, newest()}) {
    const std::uint64_t before = pub.last_seq();
    {
      auto first = d.subscribe(0, options);
      pump(pub, first);
      (void)send(pub, 1);
      ZT_CHECK(first.take()->seq() == before + 1);
    }
    pub.collect();
    (void)send(pub, 2); // nobody receives it, but it counts
    (void)send(pub, 3);

    auto again = d.subscribe(0, options);
    pump(pub, again);
    (void)send(pub, 4);
    const auto s = again.take();
    ZT_CHECK(s && s->seq() == before + 4 && s->skipped() == 0);
  }
}

ZT_TEST(seq_shows_lost_and_replaced_samples_too) {
  LocalDomain<Small> d("/test/seq/lost");
  auto               pub   = d.publisher();
  auto               queue = d.subscribe(0);
  auto               last  = d.subscribe(1, newest());
  (void)send(pub, 1); // before they joined
  pump(pub, queue, last);

  for (std::uint32_t v = 2; v <= 6; ++v) // the queue has room for 2 and 3
    (void)send(pub, v);
  const auto two = queue.take(), three = queue.take();
  ZT_CHECK(two->seq() == 2 && three->seq() == 3 && !queue.take());
  const auto six = last.take();
  ZT_CHECK(six->seq() == 6 && six->skipped() == 4); // 2 to 5, but not 1
}

ZT_TEST(seq_of_a_copy) {
  LocalDomain<Small> d("/test/seq/copy");
  auto               pub = d.publisher();
  (void)send(pub, 1);
  auto a = d.subscribe(0);
  pump(pub, a);
  (void)send(pub, 2);

  std::uint32_t value = 0;
  const auto    info  = a.take_copy(&value, sizeof value);
  ZT_CHECK(info && value == 2 && info->seq == 2 && info->skipped == 0);
}

ZT_TEST(seq_counts_samples_for_others_but_skipped_does_not) {
  LocalDomain<Small> d("/test/seq/others");
  auto               pub = d.publisher();
  auto               a = d.subscribe(0), b = d.subscribe(1);
  pump(pub, a, b);

  (void)send(pub, 1);
  (void)send(pub, 2, 16, zc::bit(1)); // for b only
  a.take()->release();
  (void)send(pub, 3);
  const auto s = a.take();
  ZT_CHECK(s->seq() == 3 && s->skipped() == 0);
}

ZT_TEST(seq_stays_with_the_sample) {
  LocalDomain<Small> d("/test/seq/move");
  auto               pub = d.publisher();
  auto               a   = d.subscribe(0);
  pump(pub, a);
  (void)send(pub, 1);
  (void)send(pub, 2);

  auto one = a.take(), two = a.take();
  ZT_CHECK(one->seq() == 1 && two->seq() == 2);
  Sub::Sample moved = std::move(*one);
  ZT_CHECK(moved.seq() == 1 && one->seq() == 0);
  moved = std::move(*two); // gives sample 1 back
  ZT_CHECK(moved.seq() == 2 && two->seq() == 0);
  (void)send(pub, 3); // may use the buffer of sample 1
  ZT_CHECK(moved.seq() == 2 && a.take()->seq() == 3);
  moved.release();
  ZT_CHECK(moved.seq() == 0);
}

ZT_TEST(seq_of_a_sample_sent_once_more) {
  LocalDomain<Small> d("/test/seq/resend");
  auto               pub = d.publisher();
  (void)send(pub, 1);
  (void)send(pub, 2);
  auto a = d.subscribe(0);
  pump(pub, a);

  auto loan = pub.loan();
  std::memset(loan.data(), 0, 16);
  ZT_CHECK(pub.publish(std::move(loan), 16, zc::bit(0), /*seq=*/2).receivers == 1);
  ZT_CHECK(pub.last_seq() == 2 && a.take()->seq() == 2);
  (void)send(pub, 3);
  ZT_CHECK(a.take()->seq() == 3);
}

ZT_TEST(seq_is_not_used_up_by_a_refused_call) {
  LocalDomain<Small> d("/test/seq/refused");
  auto               pub = d.publisher(OnMisuse::kCount);
  auto               a   = d.subscribe(0);
  pump(pub, a);

  auto loan = pub.loan();
  std::memset(loan.data(), 0, 16);
  ZT_CHECK(pub.publish(std::move(loan), 0).status == PublishStatus::kRefused);
  ZT_CHECK(pub.publish(std::move(loan), 16).receivers == 1);
  ZT_CHECK(pub.last_seq() == 1 && a.take()->seq() == 1);
}

// Subscribers that come and go, hold samples, lose some, and get some that others don't: the number is
// always the one the publisher wrote into the sample.
ZT_TEST(seq_is_right_in_any_order_of_events) {
  LocalDomain<Small>                     d("/test/seq/random");
  auto                                   pub = d.publisher();
  std::mt19937                           random(7);
  std::array<std::unique_ptr<Joined>, 2> sub;
  std::array<std::deque<Sub::Sample>, 2> held;
  unsigned                               checked = 0, wrong = 0, joins = 0;

  for (std::uint32_t v = 1; v <= 100000; ++v) {
    const unsigned c = random() % 2;
    if (random() % 50 == 0) {
      held[c].clear();
      sub[c].reset();
      pub.collect();
    }
    if (!sub[c]) {
      sub[c] = std::make_unique<Joined>(d, c, random() % 2 == 0 ? newest() : Sub::Options{});
      pump(pub, sub[c]->sub);
      ++joins;
    }

    ZT_CHECK(send(pub, v, 16, random() % 4 == 0 ? zc::bit(random() % 2) : zc::Mask{3}).status !=
             PublishStatus::kRefused);
    for (unsigned i = 0; i < 2; ++i) {
      if (!sub[i])
        continue;
      if (random() % 2 == 0)
        if (auto s = sub[i]->sub.take())
          held[i].push_back(std::move(*s));
      for (const auto &s : held[i]) {
        wrong += s.seq() != value_of(s);
        ++checked;
      }
      if (!held[i].empty() && random() % 2 == 0)
        held[i].pop_front();
    }
  }
  ZT_CHECK(wrong == 0 && checked > 50000 && joins > 1000 && pub.last_seq() == 100000);
}

ZT_TEST(seq_is_right_between_threads) {
  LocalDomain<Small>    d("/test/seq/threads");
  auto                  pub = d.publisher();
  std::atomic<unsigned> wrong{0}, taken{0};
  std::atomic<bool>     stop{false};

  std::vector<std::thread> readers;
  for (unsigned c = 0; c < 2; ++c)
    readers.emplace_back([&, c] {
      while (!stop) { // joins again and again
        auto sub = d.subscribe(c, c == 0 ? Sub::Options{} : newest());
        for (int i = 0; i < 200 && !stop; ++i) {
          std::uint32_t copy = 0;
          if (const auto s = sub.take()) {
            wrong += s->seq() != value_of(*s);
            ++taken;
          }
          if (const auto info = sub.take_copy(&copy, sizeof copy)) {
            wrong += info->seq != copy;
            ++taken;
          }
          std::this_thread::yield();
        }
      }
    });
  std::uint32_t v = 0;
  while (taken < 20000)
    (void)send_once(pub, ++v);
  stop = true;
  for (auto &r : readers)
    r.join();
  ZT_CHECK(wrong == 0 && pub.last_seq() == v);
}
