// The history of the v2 Publisher (include_v2/): a subscriber that joins late gets the last samples, in
// the buffers they were published in.
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <deque>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "direct/support.hpp"
#include "testing.hpp"
#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

using namespace zt::direct;
using namespace std::chrono_literals;
using zc::bit;

namespace {

struct Keep3 {
  static constexpr unsigned      kSubscribers = 2;
  static constexpr unsigned      kGrant       = 4;
  static constexpr unsigned      kWorking     = 1;
  static constexpr unsigned      kKeepLast    = 3;
  static constexpr unsigned      kPool        = 2 * 4 + 1 + 3;
  static constexpr std::uint16_t kRing        = 4;
  static constexpr std::size_t   kBufferSize  = 64;
};

struct SealedKeep : Keep3 {
  static constexpr std::size_t kBufferSize    = 4096;
  static constexpr bool        kSealPublished = true;
};

using Values = std::vector<std::uint32_t>;

template <class Sub> Values drain(Sub &sub) {
  Values all;
  while (auto s = sub.take())
    all.push_back(value_of(*s));
  return all;
}

} // namespace

static_assert(Publisher<Keep3>::kKeepLast == 3 && Publisher<Small>::kKeepLast == 0);

ZT_TEST(history_v2_gives_a_late_subscriber_the_last_samples_then_the_new_ones) {
  LocalDomain<Keep3> d("/test/history");
  auto               pub = d.publisher(OnMisuse::kCount);
  for (std::uint32_t v = 1; v <= 5; ++v)
    ZT_CHECK(send(pub, v).status == PublishStatus::kNoReceivers);
  ZT_CHECK(pub.kept_buffers() == 3 && pub.free_buffers() == Keep3::kPool - 3);

  auto sub = d.subscribe(0);
  pump(pub, sub);
  ZT_CHECK(send(pub, 6));
  ZT_CHECK(drain(sub) == (Values{3, 4, 5, 6}) && pub.check_invariants());
}

ZT_TEST(history_v2_hands_out_the_very_buffers_that_were_published) {
  LocalDomain<Keep3>                d("/test/history");
  auto                              pub = d.publisher(OnMisuse::kCount);
  std::vector<const std::uint8_t *> sent;
  for (int i = 0; i < 3; ++i) {
    auto loan = pub.loan();
    sent.push_back(loan.data());
    (void)pub.publish(std::move(loan), 8);
  }

  auto first = d.subscribe(0), second = d.subscribe(1);
  pump(pub, first, second);
  for (const std::uint8_t *data : sent) {
    auto a = first.take(), b = second.take();
    ZT_CHECK(a && b && a->data() == data && b->data() == data && a->size() == 8);
  }
}

ZT_TEST(history_v2_gives_what_there_is_when_less_was_published) {
  LocalDomain<Keep3> d("/test/history");
  auto               pub   = d.publisher(OnMisuse::kCount);
  auto               early = d.subscribe(0);
  pump(pub, early);
  ZT_CHECK(drain(early).empty());

  (void)send(pub, 1);
  auto late = d.subscribe(1);
  pump(pub, early, late);
  ZT_CHECK(drain(late) == (Values{1}));
  ZT_CHECK(drain(early) == (Values{1})); // once: it was there already
}

ZT_TEST(history_v2_starts_again_for_the_next_subscriber_of_a_slot) {
  LocalDomain<Keep3> d("/test/history");
  auto               pub = d.publisher(OnMisuse::kCount);
  for (std::uint32_t v = 1; v <= 3; ++v)
    (void)send(pub, v);

  for (int i = 0; i < 3; ++i) {
    auto sub = d.subscribe(0);
    pump(pub, sub);
    auto held = sub.take(); // leaves with one sample in hand and two not taken
    ZT_CHECK(held && value_of(*held) == 1);
  }
  pub.collect();
  ZT_CHECK(pub.held(0) == 0 && pub.kept_buffers() == 3 && pub.check_invariants());
}

ZT_TEST(history_v2_latest_delivery_gets_only_the_newest) {
  LocalDomain<Keep3> d("/test/history");
  auto               pub = d.publisher(OnMisuse::kCount);
  for (std::uint32_t v = 1; v <= 3; ++v)
    (void)send(pub, v);

  auto sub = d.subscribe(0, {Delivery::kLatest});
  pump(pub, sub);
  ZT_CHECK(drain(sub) == (Values{3}));
  (void)send(pub, 4);
  ZT_CHECK(drain(sub) == (Values{4}) && pub.check_invariants());
}

ZT_TEST(history_v2_does_not_show_samples_addressed_to_others) {
  LocalDomain<Keep3> d("/test/history");
  auto               pub = d.publisher(OnMisuse::kCount);
  auto               one = d.subscribe(0);
  pump(pub, one);

  (void)send(pub, 1);
  for (std::uint32_t v = 100; v < 200; ++v) { // these use the other buffers over and over
    ZT_CHECK(send(pub, v, 16, bit(0)) || pub.held(0) == Keep3::kGrant);
    (void)drain(one);
  }
  (void)send(pub, 2);

  auto two = d.subscribe(1);
  pump(pub, one, two);
  ZT_CHECK(drain(two) == (Values{1, 2}));
}

ZT_TEST(history_v2_never_leaves_the_publisher_without_a_buffer) {
  LocalDomain<Keep3> d("/test/history");
  auto               pub = d.publisher(OnMisuse::kCount);
  auto               a = d.subscribe(0), b = d.subscribe(1);
  pump(pub, a, b);

  using Sample = std::decay_t<decltype(*a.take())>;
  std::vector<Sample> pinned; // different samples in the two slots: the worst case for the pool
  for (std::uint32_t v = 1; v <= 2 * Keep3::kGrant; ++v) {
    ZT_CHECK(send(pub, v, 16, bit(v % 2)));
    auto s = v % 2 == 0 ? a.take() : b.take();
    ZT_CHECK(s.has_value());
    pinned.push_back(std::move(*s));
  }

  int refused = 0;
  for (std::uint32_t v = 100; v < 1100; ++v)
    refused += send(pub, v).status == PublishStatus::kRefused;
  ZT_CHECK(refused == 0 && pub.kept_buffers() == 3 && pub.check_invariants());
  for (std::uint32_t v = 1; v <= 2 * Keep3::kGrant; ++v)
    ZT_CHECK(value_of(pinned[v - 1]) == v); // and nobody's sample was overwritten
}

ZT_TEST(history_v2_works_with_sealed_buffers) {
  LocalDomain<SealedKeep> d("/test/history");
  auto                    pub = d.publisher(OnMisuse::kCount);
  for (std::uint32_t v = 1; v <= 40; ++v) // every buffer is written, sealed and written again
    (void)send(pub, v);
  auto sub = d.subscribe(0);
  pump(pub, sub);
  ZT_CHECK(drain(sub) == (Values{38, 39, 40}));
}

// wait_for() polls while joining and may sleep once it is serving. give_history()
// wakes it for the case that it fell asleep between the two: admitted, but the
// history not posted yet. That window is too short to be hit here on purpose; with
// a pause of 50 ms put into it, this test fails without the wake and passes with it.
ZT_TEST(history_v2_wakes_a_subscriber_that_sleeps) {
  LocalDomain<Keep3> d("/test/history");
  auto               pub = d.publisher(OnMisuse::kCount);
  (void)send(pub, 7);

  std::atomic<bool> done{false};
  std::uint32_t     got = 0;
  std::thread       t([&] {
    auto       sub   = d.subscribe(0, {Delivery::kQueue, true});
    const auto until = std::chrono::steady_clock::now() + 5s;
    while (got == 0 && std::chrono::steady_clock::now() < until) {
      if (auto s = sub.take())
        got = value_of(*s);
      else
        (void)sub.wait_for(5s);
    }
    done = true;
  });
  const auto        t0 = std::chrono::steady_clock::now();
  while (!done) {
    pub.collect();
    std::this_thread::sleep_for(1ms);
  }
  t.join();
  ZT_CHECK(got == 7 && std::chrono::steady_clock::now() - t0 < 4s);
}

ZT_TEST(history_v2_reaches_a_subscriber_in_another_process) {
  const std::string topic = "/test/history_" + std::to_string(::getpid());
  int               go[2];
  ZT_CHECK(::pipe(go) == 0);

  const pid_t child = ::fork();
  if (child == 0) {
    char c = 0;
    if (::read(go[0], &c, 1) != 1) // starts after the fifth sample
      ::_exit(2);
    zc::direct::posix::TopicClient<Keep3> client(topic);
    if (!client.ok())
      ::_exit(3);
    Values     got;
    const auto until = std::chrono::steady_clock::now() + 5s;
    while (got.size() < 4 && std::chrono::steady_clock::now() < until)
      if (auto s = client.subscriber().take())
        got.push_back(value_of(*s));
    ::_exit(got == (Values{3, 4, 5, 6}) ? 0 : 4);
  }

  zc::direct::posix::TopicServer<Keep3> server(topic);
  ZT_CHECK(server.ok());
  auto pub = server.publisher();
  for (std::uint32_t v = 1; v <= 5; ++v)
    (void)send(pub, v);
  ZT_CHECK(::write(go[1], "x", 1) == 1);

  const auto until = std::chrono::steady_clock::now() + 5s;
  while (pub.serving() == 0 && std::chrono::steady_clock::now() < until)
    pub.collect();
  (void)send(pub, 6);

  int status = 0;
  ::waitpid(child, &status, 0);
  ::close(go[0]);
  ::close(go[1]);
  ZT_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

// Random publishing, taking, leaving and joining, against a list of what must be kept.
ZT_TEST(history_v2_matches_a_list_under_random_calls) {
  for (unsigned seed = 1; seed <= 5; ++seed) {
    LocalDomain<Keep3> d("/test/history");
    auto               pub = d.publisher(OnMisuse::kCount);
    using Sub              = decltype(d.subscribe(0));
    std::unique_ptr<Sub>      sub[2];
    std::deque<std::uint32_t> kept;
    std::mt19937              rng(seed);
    std::uint32_t             next  = 0;
    int                       wrong = 0, joins = 0;

    for (int i = 0; i < 20000; ++i) {
      const unsigned c = static_cast<unsigned>(rng() % 2);
      switch (rng() % 8) {
      case 0: // leave, or join and get exactly the history
        if (sub[c]) {
          sub[c].reset();
        } else {
          sub[c].reset(new Sub(d.subscribe(c)));
          pump(pub, *sub[c]);
          wrong += drain(*sub[c]) != Values(kept.begin(), kept.end());
          ++joins;
        }
        break;
      case 1:
      case 2:
        if (sub[c])
          (void)sub[c]->take();
        break;
      case 3: // to one slot only
        wrong += send(pub, ++next, 16, bit(c)).status == PublishStatus::kRefused;
        break;
      default:
        wrong += send(pub, ++next).status == PublishStatus::kRefused;
        kept.push_back(next);
        if (kept.size() > 3)
          kept.pop_front();
      }
      wrong += !pub.check_invariants() || pub.kept_buffers() != kept.size();
    }
    ZT_CHECK(wrong == 0 && joins > 100);
  }
}

// Subscribers come and go while the publisher streams: samples in order, and never overwritten.
ZT_TEST(history_v2_holds_while_threads_join_and_leave) {
  LocalDomain<Keep3> d("/test/history");
  auto               pub = d.publisher(OnMisuse::kCount);
  std::atomic<int>   running{2}, wrong{0}, with_history{0};

  auto reader = [&](unsigned slot) {
    for (int i = 0; i < 300; ++i) {
      auto          sub  = d.subscribe(slot);
      std::uint32_t last = 0;
      for (int n = 0; n < 6;) {
        auto s = sub.take();
        if (!s) {
          std::this_thread::yield();
          continue;
        }
        std::uint32_t words[16];
        std::memcpy(words, s->data(), sizeof words);
        for (const std::uint32_t w : words)
          wrong += w != words[0];
        wrong += words[0] <= last;
        with_history += n == 2 && s->skipped() == 0;
        last = words[0];
        ++n;
      }
    }
    --running;
  };
  std::thread   a(reader, 0), b(reader, 1);
  std::uint32_t value = 0;
  while (running != 0) {
    auto loan = pub.loan();
    if (!loan) {
      ++wrong;
      break;
    }
    ++value;
    for (std::size_t at = 0; at < 64; at += 4)
      std::memcpy(loan.data() + at, &value, 4);
    (void)pub.publish(std::move(loan), 64);
    std::this_thread::yield();
  }
  a.join();
  b.join();
  ZT_CHECK(wrong == 0 && with_history > 0);
}

ZT_TEST(history_v2_keeps_the_numbers_of_the_samples) {
  LocalDomain<Keep3> d("/test/history/numbers");
  auto               pub   = d.publisher();
  auto               early = d.subscribe(0);
  pump(pub, early);
  for (std::uint32_t v = 1; v <= 5; ++v) {
    (void)send(pub, v);
    ZT_CHECK(early.take()->seq() == v);
  }
  auto late = d.subscribe(1);
  pump(pub, late);
  (void)send(pub, 6);
  for (std::uint64_t n = 3; n <= 6; ++n) { // 3, 4 and 5 from the history, then the new one
    const auto s = late.take();
    ZT_CHECK(s && s->seq() == n && value_of(*s) == n && s->skipped() == 0);
  }
  ZT_CHECK(!late.take() && early.take()->seq() == 6 && pub.last_seq() == 6);
}
