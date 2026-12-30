// A grant for each subscriber (kGrants, include_v2/): the pool is no larger than the sum, and still no
// subscriber can cost another one, or the publisher, a buffer.
#include <poll.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <deque>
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
namespace px = zc::direct::posix;

namespace {

enum : unsigned { kControl, kViewer, kLogger };

struct Camera {
  static constexpr unsigned      kSubscribers = 3;
  static constexpr unsigned      kGrants[]    = {2, 2, 8}; // control, viewer, logger
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 8;
  static constexpr std::size_t   kBufferSize  = 64;
};

struct Reordered : Camera {
  static constexpr unsigned kGrants[] = {2, 8, 2};
};

// The same numbers for all of them, written both ways.
struct AllTwo {
  static constexpr unsigned      kSubscribers = 3;
  static constexpr unsigned      kGrant       = 2;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 8;
  static constexpr std::size_t   kBufferSize  = 64;
};

struct WithHistory : Camera {
  static constexpr unsigned kKeepLast = 2;
  static constexpr unsigned kPool     = 2 + 2 + 8 + 1 + 2;
};

using Traits3 = Traits<Camera>;
using Pub     = Publisher<Camera>;
using Sub     = Subscriber<Camera>;

static_assert(Traits3::kPool == 13 && Traits3::kIsolated && Traits3::kGrant == 8);
static_assert(Traits3::grant(kControl) == 2 && Traits3::grant(kLogger) == 8);
static_assert(Traits3::given_to_anyone(kViewer) && !Traits3::given_to_anyone(kLogger));
static_assert(Layout<Camera>::fingerprint() != Layout<Reordered>::fingerprint());

static_assert(Traits<AllTwo>::kPool == 7 && Traits<AllTwo>::kGrant == 2);
static_assert(Traits<AllTwo>::given_to_anyone(0) && Traits<AllTwo>::given_to_anyone(2));

// Writes `value` into a new buffer. False when there is none, which must never happen. Unlike send() it does
// not ask whether anybody had room for the sample.
template <class P> bool put(P &pub, std::uint32_t value) {
  auto loan = pub.loan();
  if (!loan)
    return false;
  std::memcpy(loan.data(), &value, sizeof value);
  return pub.publish(std::move(loan), 16).status != PublishStatus::kRefused;
}

struct Topic {
  LocalDomain<Camera> domain;
  Pub                 pub;
  std::array<Sub, 3>  sub;

  explicit Topic(const char *name)
      : domain(name), pub(domain.publisher(OnMisuse::kCount)),
        sub{domain.subscribe(kControl), domain.subscribe(kViewer), domain.subscribe(kLogger)} {
    pump(pub, sub[0], sub[1], sub[2]);
  }

  bool within_grants() const {
    return pub.held(0) <= 2 && pub.held(1) <= 2 && pub.held(2) <= 8 && pub.check_invariants();
  }
};

} // namespace

ZT_TEST(grants_v2_the_publisher_has_a_buffer_when_everybody_is_stuck) {
  Topic                    t("/test/grants/stuck");
  std::vector<Sub::Sample> stuck;
  std::uint32_t            v     = 0;
  std::size_t              least = 99;

  // The worst case: the 2 + 2 + 8 buffers are all different ones.
  for (unsigned c = 0; c < 3; ++c)
    for (unsigned i = 0; i < Traits3::grant(c); ++i) {
      ZT_CHECK(put(t.pub, ++v));
      for (unsigned other = 0; other < 3; ++other)
        while (auto s = t.sub[other].take())
          if (other == c)
            stuck.push_back(std::move(*s));
      t.pub.collect();
      least = std::min(least, t.pub.free_buffers());
    }
  ZT_CHECK(stuck.size() == 12 && least == 1);

  for (int i = 0; i < 1000; ++i)
    ZT_CHECK(put(t.pub, ++v));
  ZT_CHECK(t.pub.held(0) == 2 && t.pub.held(1) == 2 && t.pub.held(2) == 8 && t.within_grants());

  // What they hold has not changed.
  for (std::uint32_t i = 0; i < stuck.size(); ++i)
    ZT_CHECK(value_of(stuck[i]) == i + 1);
}

ZT_TEST(grants_v2_a_stuck_logger_costs_the_others_nothing) {
  Topic t("/test/grants/logger");

  for (std::uint32_t i = 1; i <= 500; ++i) {
    ZT_CHECK(put(t.pub, i));
    for (unsigned c : {kControl, kViewer}) {
      auto s = t.sub[c].take();
      ZT_CHECK(s && value_of(*s) == i && s->skipped() == 0);
    }
  }
  ZT_CHECK(t.pub.stats(kLogger).dropped == 492 && t.sub[kLogger].counters().dropped == 492);

  for (std::uint32_t i = 1; i <= 8; ++i) { // its 8 buffers bridged the first 8 samples
    auto s = t.sub[kLogger].take();
    ZT_CHECK(s && value_of(*s) == i);
  }
  ZT_CHECK(!t.sub[kLogger].take() && t.within_grants());
}

ZT_TEST(grants_v2_what_one_does_not_use_is_not_lent_to_another) {
  LocalDomain<Camera> d("/test/grants/lent");
  auto                pub     = d.publisher(OnMisuse::kCount);
  auto                control = d.subscribe(kControl); // no logger: its 8 stay free
  pump(pub, control);

  for (std::uint32_t i = 1; i <= 50; ++i)
    ZT_CHECK(put(pub, i));
  ZT_CHECK(pub.held(kControl) == 2 && pub.stats(kControl).dropped == 48);
  ZT_CHECK(pub.free_buffers() == 11);

  auto logger = d.subscribe(kLogger); // and are there when it comes
  pump(pub, logger);
  for (std::uint32_t i = 1; i <= 50; ++i)
    ZT_CHECK(put(pub, i));
  ZT_CHECK(pub.held(kLogger) == 8 && pub.check_invariants());
}

ZT_TEST(grants_v2_latest_delivery_keeps_to_its_grant_too) {
  LocalDomain<Camera> d("/test/grants/latest");
  auto                pub    = d.publisher(OnMisuse::kCount);
  auto                viewer = d.subscribe(kViewer, {Delivery::kLatest});
  auto                logger = d.subscribe(kLogger, {Delivery::kLatest});
  pump(pub, viewer, logger);

  std::vector<Sub::Sample> stuck[2];
  for (std::uint32_t i = 1; i <= 100; ++i) {
    ZT_CHECK(put(pub, i));
    if (auto s = viewer.take())
      stuck[0].push_back(std::move(*s));
    if (auto s = logger.take())
      stuck[1].push_back(std::move(*s));
  }
  ZT_CHECK(stuck[0].size() == 2 && stuck[1].size() == 8 && pub.check_invariants());

  stuck[0].clear();
  ZT_CHECK(put(pub, 101));
  auto s = viewer.take();
  ZT_CHECK(s && value_of(*s) == 101); // the newest again
}

ZT_TEST(grants_v2_every_subscriber_gets_the_whole_history) {
  LocalDomain<WithHistory> d("/test/grants/history");
  auto                     pub = d.publisher(OnMisuse::kCount);
  for (std::uint32_t i = 1; i <= 5; ++i)
    ZT_CHECK(put(pub, i));

  auto control = d.subscribe(kControl);
  auto logger  = d.subscribe(kLogger);
  pump(pub, control, logger);
  for (auto *sub : {&control, &logger})
    for (std::uint32_t want : {4u, 5u}) {
      auto s = sub->take();
      ZT_CHECK(s && value_of(*s) == want);
    }
  ZT_CHECK(pub.check_invariants());
}

ZT_TEST(grants_v2_a_larger_grant_is_only_for_who_asks_for_it) {
  LocalDomain<Camera> d("/test/grants/any");
  auto                pub = d.publisher(OnMisuse::kCount);

  auto a = d.subscribe();
  auto b = d.subscribe();
  auto c = d.subscribe(); // only the logger's place is left
  ZT_CHECK(a.slot() == kControl && b.slot() == kViewer);
  ZT_CHECK(c.state() == SubscriberState::kRefused && c.refusal() == Refusal::kSlotBusy);

  auto logger = d.subscribe(kLogger);
  pump(pub, a, b, logger);
  ZT_CHECK(logger.state() == SubscriberState::kServing);

  LocalDomain<AllTwo> same("/test/grants/same"); // with one grant for all, any slot is any slot
  auto                x = same.subscribe(), y = same.subscribe(), z = same.subscribe();
  ZT_CHECK(x.slot() == 0 && y.slot() == 1 && z.slot() == 2);
}

// Any mix of taking, holding and giving back, in any order.
ZT_TEST(grants_v2_hold_in_any_order_of_events) {
  Topic                                   t("/test/grants/random");
  std::mt19937                            random(1);
  std::array<std::deque<Sub::Sample>, 3>  held;
  std::array<std::uint32_t, 3>            last{};
  std::array<std::size_t, 3>              most{};
  std::array<std::uint64_t, 3>            taken{}, skipped{};

  for (std::uint32_t v = 1; v <= 100000; ++v) {
    ZT_CHECK(put(t.pub, v));
    for (unsigned c = 0; c < 3; ++c) {
      while (!held[c].empty() && random() % 3 == 0) { // gives back any of them
        std::swap(held[c][random() % held[c].size()], held[c].back());
        held[c].pop_back();
      }
      while (random() % 4 != 0) {
        auto s = t.sub[c].take();
        if (!s)
          break;
        ZT_CHECK(value_of(*s) == last[c] + s->skipped() + 1); // nothing lost unseen
        last[c] = value_of(*s);
        ++taken[c];
        skipped[c] += s->skipped();
        held[c].push_back(std::move(*s));
      }
      most[c] = std::max(most[c], held[c].size());
      ZT_CHECK(held[c].size() <= Traits3::grant(c));
    }
    if (v % 16 == 0)
      ZT_CHECK(t.within_grants());
  }
  ZT_CHECK(most[0] == 2 && most[1] == 2 && most[2] == 8); // everybody reached its limit
  ZT_CHECK(skipped[0] > 0 && skipped[2] < skipped[0]);    // more buffers, fewer losses
}

ZT_TEST(grants_v2_hold_between_threads) {
  LocalDomain<Camera>   d("/test/grants/threads");
  auto                  pub = d.publisher(OnMisuse::kCount);
  std::atomic<unsigned> bad{0};
  std::atomic<bool>     stop{false};

  std::vector<std::thread> readers;
  for (unsigned c = 0; c < 3; ++c)
    readers.emplace_back([&, c] {
      auto                    sub = d.subscribe(c);
      std::deque<Sub::Sample> held;
      std::uint32_t           last = 0;
      while (!stop) {
        if (auto s = sub.take()) {
          bad += value_of(*s) <= last;
          last = value_of(*s);
          held.push_back(std::move(*s));
        } else {
          std::this_thread::yield();
        }
        bad += held.size() > Traits3::grant(c);
        if (held.size() == Traits3::grant(c)) { // checks the oldest again, then gives it back
          const std::uint32_t v = value_of(held.front());
          bad += held.size() > 1 && v >= value_of(held.back());
          held.pop_front();
        }
      }
    });

  while (pub.serving() != 7)
    pub.collect();
  for (std::uint32_t v = 1; v <= 100000; ++v)
    bad += !put(pub, v);
  stop = true;
  for (auto &r : readers)
    r.join();
  ZT_CHECK(bad == 0 && pub.check_invariants());
}

// ---- between processes

namespace {

// Runs the publisher's housekeeping until `done` holds, two seconds at most.
template <class Done> bool serve_until(Pub &pub, Done done) {
  const auto until = std::chrono::steady_clock::now() + 2s;
  while (!done()) {
    if (std::chrono::steady_clock::now() > until)
      return false;
    pub.collect();
    ::usleep(200);
  }
  return true;
}

px::TopicServer<Camera>::Options fast_server() {
  px::TopicServer<Camera>::Options o;
  o.poll_every = 1;
  return o;
}

px::TopicClient<Camera>::Options in_slot(std::uint32_t slot) {
  px::TopicClient<Camera>::Options o;
  o.slot = slot;
  return o;
}

} // namespace

ZT_TEST(grants_v2_a_process_gets_the_larger_grant_only_by_its_number) {
  const std::string       topic = "/test/grants_any_" + std::to_string(::getpid());
  px::TopicServer<Camera> server(topic, fast_server());
  auto                    pub = server.publisher(OnMisuse::kCount);

  // Joins, tells how it went, and stays until it is killed.
  auto join = [&](std::uint32_t wanted) {
    int answer[2];
    ZT_CHECK(::pipe(answer) == 0);
    const pid_t p = ::fork();
    if (p == 0) {
      px::TopicClient<Camera> client(topic, in_slot(wanted));
      const int               a = client.ok() ? int(client.slot()) : 100 + int(client.status());
      (void)!::write(answer[1], &a, sizeof a);
      for (;;)
        ::pause();
    }
    ::close(answer[1]);
    int a = -1;
    ZT_CHECK(serve_until(pub, [&] {
      pollfd f{answer[0], POLLIN, 0};
      return ::poll(&f, 1, 0) == 1 && ::read(answer[0], &a, sizeof a) == sizeof a;
    }));
    ::close(answer[0]);
    return std::pair<pid_t, int>(p, a);
  };

  const auto a = join(px::kAnySlot), b = join(px::kAnySlot), c = join(px::kAnySlot);
  ZT_CHECK(a.second == kControl && b.second == kViewer);
  ZT_CHECK(c.second == 100 + int(px::Handshake::kNoSlot)); // although slot 2 is free
  const auto logger = join(kLogger);
  ZT_CHECK(logger.second == kLogger);

  for (pid_t p : {a.first, b.first, c.first, logger.first}) {
    ::kill(p, SIGKILL);
    ::waitpid(p, nullptr, 0);
  }
}

ZT_TEST(grants_v2_a_killed_logger_gives_all_its_buffers_back) {
  const std::string topic = "/test/grants_killed_" + std::to_string(::getpid());

  const pid_t child = ::fork();
  if (child == 0) {
    px::TopicClient<Camera> client(topic, in_slot(kLogger));
    std::vector<Sub::Sample> held;
    while (held.size() < 8)
      if (auto s = client.subscriber().take())
        held.push_back(std::move(*s));
      else
        client.subscriber().wait_for(10ms);
    ::kill(::getpid(), SIGKILL); // dies with all 8 of them
    ::_exit(9);
  }

  px::TopicServer<Camera> server(topic, fast_server());
  auto                    pub = server.publisher(OnMisuse::kCount);
  ZT_CHECK(serve_until(pub, [&] { return pub.serving() == zc::bit(kLogger); }));
  for (std::uint32_t i = 1; i <= 100; ++i) // most of them are lost: it holds 8
    ZT_CHECK(put(pub, i));

  int status = 0;
  ZT_CHECK(serve_until(pub, [&] { return ::waitpid(child, &status, WNOHANG) == child; }));
  ZT_CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
  ZT_CHECK(serve_until(pub, [&] { return pub.slot_free(kLogger); }));
  ZT_CHECK(pub.held(kLogger) == 0 && pub.free_buffers() == 13 && pub.check_invariants());
}
