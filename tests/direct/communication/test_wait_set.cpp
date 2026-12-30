// WaitSet (include_v2/): one thread that sleeps on several subscribers at once.
#include <signal.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <ctime>
#include <string>
#include <thread>
#include <vector>

#include "direct/support.hpp"
#include "testing.hpp"
#include "zc/direct/communication/wait_set.hpp"
#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

using namespace zt::direct;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

namespace {

// Slots for one more: a third kind of topic next to Small and Wide.
struct Big {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = 8;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 8;
  static constexpr std::size_t   kBufferSize  = 4096;
};

constexpr auto kQueue  = Delivery::kQueue;
constexpr auto kLatest = Delivery::kLatest;

// What this thread has really computed: small while it sleeps, as long as the wait when it polls.
std::chrono::nanoseconds cpu_time() {
  timespec t{};
  ::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t);
  return std::chrono::seconds(t.tv_sec) + std::chrono::nanoseconds(t.tv_nsec);
}

void spin(std::uint32_t rounds) {
  for (volatile std::uint32_t left = rounds; left != 0;) // volatile, or the loop is optimised away
    left = left - 1;
}

// Rounds of spin() that take as long as the way from one sample to falling asleep for the next: a few
// readings of the clock, which is slow on some machines, and a microsecond.
std::uint32_t rounds_until_asleep() {
  const auto t0 = Clock::now();
  for (int i = 0; i < 1000; ++i)
    (void)Clock::now();
  const auto t1 = Clock::now();
  spin(1000000);
  const std::chrono::duration<double, std::nano> clock = (t1 - t0) / 1000,
                                                 round = (Clock::now() - t1) / 1000;
  return static_cast<std::uint32_t>((4 * clock.count() + 1000) / (round.count() / 1000)) + 1;
}

} // namespace

ZT_TEST(wait_set_tells_at_once_which_subscribers_have_a_sample) {
  LocalDomain<Small> a("/test/a");
  LocalDomain<Wide>  b("/test/b");
  LocalDomain<Big>   c("/test/c");
  auto               pa = a.publisher();
  auto               pb = b.publisher();
  auto               pc = c.publisher();
  auto               sa = a.subscribe(1, {kQueue, true});
  auto               sb = b.subscribe(2, {kLatest, true});
  auto               sc = c.subscribe(0, {kQueue, true});
  pump(pa, sa);
  pump(pb, sb);
  pump(pc, sc);

  WaitSet<>      set;
  const unsigned ia = set.add(sa), ib = set.add(sb), ic = set.add(sc);
  ZT_CHECK(set.live() == 3 && !set.wait_for(0ns));

  (void)send(pa, 1);
  (void)send(pc, 3);
  for (int again = 0; again < 2; ++again) { // as long as nobody takes them
    const auto w = set.wait_for(10s);
    ZT_CHECK(w && w.is_ready(ia) && !w.is_ready(ib) && w.is_ready(ic) && w.ended == 0);
  }
  ZT_CHECK(value_of(*sa.take()) == 1 && value_of(*sc.take()) == 3);
  (void)send(pb, 2);
  ZT_CHECK(set.wait_for(0ns).ready == 1ull << ib && value_of(*sb.take()) == 2);
  ZT_CHECK(!set.wait_for(0ns));
}

ZT_TEST(wait_set_is_woken_by_each_of_its_topics) {
  LocalDomain<Small> a("/test/a");
  LocalDomain<Wide>  b("/test/b");
  LocalDomain<Big>   c("/test/c");
  auto               pa = a.publisher();
  auto               pb = b.publisher();
  auto               pc = c.publisher();
  auto               sa = a.subscribe(1, {kQueue, true});
  auto               sb = b.subscribe(2, {kLatest, true});
  auto               sc = c.subscribe(0, {kQueue, true});
  pump(pa, sa);
  pump(pb, sb);
  pump(pc, sc);

  WaitSet<3> set;
  set.add(sa);
  set.add(sb);
  set.add(sc);
  for (unsigned topic = 0; topic < 3; ++topic) {
    std::thread sender([&] {
      std::this_thread::sleep_for(20ms); // it falls asleep
      if (topic == 0)
        (void)send(pa, 7);
      if (topic == 1)
        (void)send(pb, 7);
      if (topic == 2)
        (void)send(pc, 7);
    });
    const auto  t0 = Clock::now();
    const auto  w  = set.wait_for(10s);
    ZT_CHECK(w.ready == 1ull << topic && w.ended == 0 && Clock::now() - t0 < 5s);
    sender.join();
    ZT_CHECK((topic == 0   ? value_of(*sa.take())
              : topic == 1 ? value_of(*sb.take())
                           : value_of(*sc.take())) == 7);
  }
}

ZT_TEST(wait_set_sleeps_until_the_time_runs_out) {
  LocalDomain<Small> a("/test/a"), b("/test/b");
  auto               pa = a.publisher();
  auto               pb = b.publisher();
  auto               sa = a.subscribe(0, {kQueue, true});
  auto               sb = b.subscribe(0, {kQueue, true});
  pump(pa, sa);
  pump(pb, sb);
  WaitSet<> set;
  set.add(sa);
  set.add(sb);

  const auto t0   = Clock::now();
  const auto c0   = cpu_time();
  const auto w    = set.wait_for(200ms);
  const auto took = Clock::now() - t0;
  ZT_CHECK(!w && took >= 200ms && took < 2s);
  ZT_CHECK(cpu_time() - c0 < 50ms);
}

ZT_TEST(wait_set_waits_without_a_limit) {
  LocalDomain<Small> a("/test/a");
  auto               pa = a.publisher();
  auto               sa = a.subscribe(0, {kQueue, true});
  pump(pa, sa);
  WaitSet<> set;
  set.add(sa);

  std::thread sender([&] {
    std::this_thread::sleep_for(20ms);
    (void)send(pa, 7);
  });
  ZT_CHECK(set.wait_for(std::chrono::nanoseconds::max()).ready == 1);
  sender.join();
}

ZT_TEST(wait_set_reports_a_stopped_publisher_once_and_goes_on_with_the_others) {
  LocalDomain<Small> a("/test/a"), b("/test/b");
  auto               sa = a.subscribe(0, {kQueue, true});
  auto               sb = b.subscribe(0, {kQueue, true});
  auto               pb = b.publisher();
  pump(pb, sb);

  WaitSet<>      set;
  const unsigned ia = set.add(sa), ib = set.add(sb);
  std::thread    owner([&] {
    {
      auto pub = a.publisher();
      while (pub.serving() == 0)
        pub.collect();
      (void)send(pub, 1);
      std::this_thread::sleep_for(50ms); // the other thread falls asleep
      (void)send(pub, 2);
    } // stops with its last sample still to be taken
    std::this_thread::sleep_for(50ms);
    (void)send(pb, 3);
  });

  // The samples first, in order, then the end.
  std::vector<std::uint32_t> got;
  int                        ends = 0, wrong = 0;
  while (got.size() < 3) {
    const auto w = set.wait_for(10s);
    if (!w) {
      ++wrong;
      break;
    }
    ends += w.has_ended(ia);
    wrong += w.has_ended(ib) || (w.has_ended(ia) && got.size() != 2);
    if (w.is_ready(ia))
      got.push_back(value_of(*sa.take()));
    if (w.is_ready(ib))
      got.push_back(value_of(*sb.take()));
  }
  owner.join();
  ZT_CHECK(got == (std::vector<std::uint32_t>{1, 2, 3}) && ends == 1 && wrong == 0);
  ZT_CHECK(sa.state() == SubscriberState::kPublisherGone && set.live() == 1);
  ZT_CHECK(set.remove(sa) && !set.remove(sa) && set.live() == 1);
}

ZT_TEST(wait_set_with_nobody_left_does_not_wait) {
  LocalDomain<Small> a("/test/a");
  auto               pa      = a.publisher();
  auto               sa      = a.subscribe(0, {kQueue, true});
  auto               refused = a.subscribe(0, {kQueue, true}); // the slot is held
  pump(pa, sa);

  WaitSet<>  set;
  const auto t0 = Clock::now();
  ZT_CHECK(!set.wait_for(10s)); // empty
  const unsigned ir = set.add(refused);
  ZT_CHECK(set.wait_for(10s).ended == 1ull << ir && !set.wait_for(10s) && set.live() == 0);
  const unsigned ia = set.add(sa);
  sa.leave();
  ZT_CHECK(set.wait_for(10s).ended == 1ull << ia && !set.wait_for(10s));
  ZT_CHECK(Clock::now() - t0 < 5s);
}

ZT_TEST(wait_set_does_not_spin_on_a_subscriber_that_is_leaving) {
  LocalDomain<Small> a("/test/a");
  auto               pa = a.publisher();
  auto               sa = a.subscribe(0, {kQueue, true});
  pump(pa, sa);
  (void)send(pa, 1);
  (void)send(pa, 2);
  WaitSet<> set;
  set.add(sa);

  auto held = sa.take();
  sa.leave(); // waits for `held`; the second sample will not be given out any more
  const auto w = set.wait_for(0ns);
  ZT_CHECK(w.ready == 0 && w.ended == 1 && !set.wait_for(0ns));
}

ZT_TEST(wait_set_takes_only_what_it_can_wait_for) {
  LocalDomain<Wide> a("/test/a");
  auto              pa      = a.publisher();
  auto              polling = a.subscribe(0, {kQueue, false});
  auto              one     = a.subscribe(1, {kQueue, true});
  auto              two     = a.subscribe(2, {kQueue, true});
  pump(pa, polling, one, two);

  WaitSet<1> set;
  ZT_CHECK(set.add(polling) == set.kNotAdded); // no publisher would wake it
  ZT_CHECK(set.add(one) == 0);
  ZT_CHECK(set.add(one) == set.kNotAdded); // twice
  ZT_CHECK(set.add(two) == set.kNotAdded); // full
  (void)send(pa, 1);
  ZT_CHECK(set.wait_for(0ns).ready == 1);
  ZT_CHECK(set.remove(one) && !set.wait_for(0ns));
  ZT_CHECK(set.add(two) == 0 && set.wait_for(0ns).ready == 1);
}

ZT_TEST(wait_set_sleeps_while_a_topic_has_no_publisher_yet) {
  LocalDomain<Small> a("/test/a"), b("/test/b");
  auto               pb = b.publisher();
  auto               sa = a.subscribe(0, {kQueue, true}); // its publisher starts later
  auto               sb = b.subscribe(0, {kQueue, true});
  pump(pb, sb);
  WaitSet<>      set;
  const unsigned ia = set.add(sa), ib = set.add(sb);

  const auto c0 = cpu_time();
  ZT_CHECK(!set.wait_for(200ms));
  ZT_CHECK(cpu_time() - c0 < 100ms);

  std::atomic<bool> done{false};
  std::thread       owner([&] {
    std::this_thread::sleep_for(20ms);
    (void)send(pb, 1);
    auto pub = a.publisher();
    while (pub.serving() == 0)
      pub.collect();
    (void)send(pub, 2);
    while (!done)
      std::this_thread::sleep_for(1ms);
  });
  ZT_CHECK(set.wait_for(10s).ready == 1ull << ib && value_of(*sb.take()) == 1);
  ZT_CHECK(set.wait_for(10s).ready == 1ull << ia && value_of(*sa.take()) == 2);
  done = true;
  owner.join();
}

// The publishers take turns, and the next one sends only when the last sample was taken. So exactly one
// wake-up is on its way at any time, and when it gets lost the set sleeps until the time runs out. The
// pause before sending goes through all lengths, to hit every moment between looking and sleeping.
ZT_TEST(wait_set_loses_no_wake_up) {
  constexpr std::uint32_t    kN      = 100000;
  const std::uint32_t        longest = rounds_until_asleep();
  LocalDomain<Small>         domains[3];
  std::thread                owners[3];
  std::atomic<std::uint32_t> turn{0}; // samples taken
  for (unsigned p = 0; p < 3; ++p)
    owners[p] = std::thread([&, p] {
      auto pub = domains[p].publisher();
      while (pub.serving() == 0)
        pub.collect();
      for (std::uint32_t v = p; v < kN; v += 3) {
        while (turn.load(std::memory_order_acquire) < v)
          pub.collect();
        spin(static_cast<std::uint32_t>(std::uint64_t{v} * 7919 % longest));
        (void)send(pub, v);
      }
      while (turn.load(std::memory_order_acquire) < kN)
        std::this_thread::sleep_for(1ms);
    });

  {
    auto s0 = domains[0].subscribe(0, {kQueue, true});
    auto s1 = domains[1].subscribe(0, {kLatest, true});
    auto s2 = domains[2].subscribe(0, {kQueue, true});

    decltype(&s0) subs[3] = {&s0, &s1, &s2};
    WaitSet<>     set;
    for (auto *s : subs)
      (void)set.add(*s);

    int wrong = 0, late = 0;
    for (std::uint32_t v = 0; v < kN && wrong + late == 0; ++v) {
      const auto t0 = Clock::now();
      const auto w  = set.wait_for(3s);
      late += !w || Clock::now() - t0 > 2s;
      if (w.ready == 1ull << v % 3 && w.ended == 0)
        wrong += value_of(*subs[v % 3]->take()) != v;
      else
        ++wrong;
      turn.store(v + 1, std::memory_order_release);
    }
    ZT_CHECK(wrong == 0 && late == 0);
    turn = kN;
    for (auto &o : owners)
      o.join();
  }
}

// All three send as soon as their last sample was taken, whatever the others do.
ZT_TEST(wait_set_keeps_up_with_three_publishers_at_once) {
  constexpr std::uint32_t kN = 20000;
  LocalDomain<Small>      domains[3];
  std::thread             owners[3];
  std::atomic<bool>       done{false};
  for (unsigned p = 0; p < 3; ++p)
    owners[p] = std::thread([&, p] {
      auto pub = domains[p].publisher();
      while (pub.serving() == 0)
        pub.collect();
      for (std::uint32_t v = 1; v <= kN && !done; ++v) {
        while (pub.held(0) != 0 && !done) // one at a time: the other side has to sleep often
          pub.collect();
        (void)send(pub, v);
      }
      while (!done)
        std::this_thread::sleep_for(1ms);
    });

  {
    auto s0 = domains[0].subscribe(0, {kQueue, true});
    auto s1 = domains[1].subscribe(0, {kLatest, true});
    auto s2 = domains[2].subscribe(0, {kQueue, true});

    decltype(&s0) subs[3] = {&s0, &s1, &s2};
    WaitSet<4>    set;
    for (auto *s : subs)
      (void)set.add(*s);

    std::uint32_t next[3] = {1, 1, 1};
    int           wrong = 0, late = 0;
    while (std::min({next[0], next[1], next[2]}) <= kN && wrong + late == 0) {
      const auto t0 = Clock::now();
      const auto w  = set.wait_for(3s);
      late += !w || Clock::now() - t0 > 2s;
      wrong += w.ended != 0;
      for (unsigned p = 0; p < 3; ++p)
        if (w.is_ready(p))
          wrong += value_of(*subs[p]->take()) != next[p]++;
    }
    ZT_CHECK(wrong == 0 && late == 0);
    done = true;
    for (auto &o : owners)
      o.join();
  }
}

ZT_TEST(wait_set_is_woken_by_other_processes) {
  const std::string topic = "/test/wait_set_" + std::to_string(::getpid()) + "_";
  constexpr int     kEach = 20;
  pid_t             child[2];
  for (int p = 0; p < 2; ++p)
    if ((child[p] = ::fork()) == 0) {
      zc::direct::posix::TopicServer<Small> server(topic + std::to_string(p));
      if (!server.ok())
        ::_exit(2);
      {
        auto       pub   = server.publisher();
        const auto until = Clock::now() + 5s;
        while (pub.serving() == 0 && Clock::now() < until)
          pub.collect();
        for (int i = 1; i <= kEach; ++i) {
          std::this_thread::sleep_for(2ms);
          while (pub.held(0) == Small::kGrant && Clock::now() < until)
            pub.collect();
          (void)send(pub, static_cast<std::uint32_t>(i));
        }
      } // stops: the other side is woken for that as well
      std::this_thread::sleep_for(100ms);
      ::_exit(0);
    }

  {
    zc::direct::posix::TopicClient<Small>::Options o;
    o.subscriber = {kQueue, true};
    zc::direct::posix::TopicClient<Small> c0(topic + "0", o), c1(topic + "1", o);
    ZT_CHECK(c0.ok() && c1.ok());
    if (c0.ok() && c1.ok()) {
      Subscriber<Small> *subs[2] = {&c0.subscriber(), &c1.subscriber()};
      WaitSet<>          set;
      set.add(*subs[0]);
      set.add(*subs[1]);
      int        got[2] = {0, 0}, ends = 0, wrong = 0;
      const auto c = cpu_time();
      while (set.live() != 0 && wrong == 0) {
        const auto w = set.wait_for(5s);
        wrong += !w;
        ends += w.has_ended(0) + w.has_ended(1);
        for (unsigned p = 0; p < 2; ++p)
          if (w.is_ready(p))
            wrong += value_of(*subs[p]->take()) != static_cast<std::uint32_t>(++got[p]);
      }
      ZT_CHECK(wrong == 0 && ends == 2 && got[0] == kEach && got[1] == kEach);
      ZT_CHECK(cpu_time() - c < 20ms);
    }
  }
  for (const pid_t p : child) {
    int status = 1;
    ::waitpid(p, &status, 0);
    ZT_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  }
}

// Two publisher processes; one is killed. The set tells it, also when the other one sends so often that
// wait_for() hardly ever sleeps, and goes on with the other.
ZT_TEST(wait_set_notices_a_publisher_that_was_killed) {
  for (const unsigned pause_us : {50000u, 0u}) {
    const std::string base =
        "/test/waitset_kill_" + std::to_string(::getpid()) + "_" + std::to_string(pause_us);
    const auto start = [&](const char *name, unsigned pause) {
      const pid_t p = ::fork();
      if (p != 0)
        return p;
      ::prctl(PR_SET_PDEATHSIG, SIGKILL);
      posix::TopicServer<Wide>::Options o;
      o.poll_every = 1;
      posix::TopicServer<Wide> server(base + name, o);
      auto                     pub = server.publisher();
      for (std::uint32_t v = 1;; ++v) {
        (void)send_once(pub, v);
        ::usleep(pause);
      }
    };
    const pid_t doomed = start("a", 1000), other = start("b", pause_us);

    posix::TopicClient<Wide>::Options o;
    o.subscriber = {kQueue, true};
    posix::TopicClient<Wide> a(base + "a", o), b(base + "b", o);
    ZT_CHECK(a.ok() && b.ok());
    WaitSet<>      set;
    const unsigned ia = set.add(a.subscriber()), ib = set.add(b.subscriber());

    unsigned   from_a = 0, from_b = 0, ended = 0;
    const auto run = [&](Clock::duration time) {
      const auto until = Clock::now() + time;
      while (Clock::now() < until && ended == 0) {
        const auto woken = set.wait_for(2s);
        while (a.subscriber().take())
          ++from_a;
        while (from_b % 64 != 63 && b.subscriber().take())
          ++from_b;
        from_b += from_b % 64 == 63; // leaves a sample waiting now and then
        ended += woken.has_ended(ia);
        ZT_CHECK(!woken.has_ended(ib));
      }
    };
    run(100ms);
    ZT_CHECK(from_a > 0 && from_b > 0 && ended == 0);

    ::kill(doomed, SIGKILL);
    ::waitpid(doomed, nullptr, 0);
    const auto killed = Clock::now();
    run(3s);
    ZT_CHECK(ended == 1 && Clock::now() - killed < 1s);
    ZT_CHECK(a.subscriber().state() == SubscriberState::kPublisherGone && set.live() == 1);

    const unsigned before = from_b;
    ended                 = 0;
    run(120ms);
    ZT_CHECK(from_b > before && ended == 0 && b.subscriber().state() == SubscriberState::kServing);
    ::kill(other, SIGKILL);
    ::waitpid(other, nullptr, 0);
  }
}

ZT_TEST(wait_set_notices_a_killed_publisher_while_everything_is_quiet) {
  const std::string topic = "/test/waitset_quiet_" + std::to_string(::getpid());
  const pid_t       p     = ::fork();
  if (p == 0) {
    ::prctl(PR_SET_PDEATHSIG, SIGKILL);
    posix::TopicServer<Small>::Options o;
    o.poll_every = 1;
    posix::TopicServer<Small> server(topic, o);
    auto                      pub = server.publisher();
    while (pub.serving() == 0)
      pub.collect();
    (void)send(pub, 1);
    ::usleep(250000);
    ::raise(SIGKILL);
  }
  posix::TopicClient<Small>::Options o;
  o.subscriber = {kQueue, true};
  posix::TopicClient<Small> client(topic, o);
  WaitSet<>                 set;
  const unsigned            i = set.add(client.subscriber());
  ZT_CHECK(client.ok() && set.wait_for(2s).is_ready(i) && client.subscriber().take());

  const auto start = Clock::now();
  const auto cpu   = cpu_time();
  ZT_CHECK(set.wait_for(10s).has_ended(i)); // one wait: nothing else wakes it
  const auto took = Clock::now() - start;
  ZT_CHECK(took > 200ms && took < 1500ms && cpu_time() - cpu < 50ms);
  ZT_CHECK(set.live() == 0);
  ::waitpid(p, nullptr, 0);
}
