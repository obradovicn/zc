// A node that reads several topics: three ways to wait for the next sample.
//
//   bench_wait_set [--cpus 0,1]     the publishers' core, the node's core
//
// analysis/iceoryx2/iceoryx2_wait_set.rs is the same for iceoryx2.
//
//   poll     one thread asks every subscriber in a loop, never sleeps
//   threads  one thread per topic, each asleep in Subscriber::wait_for()
//   set      one thread asleep in WaitSet::wait_for() (include_v2/)
//
// bench=wait      a sample every `period_us`, on one topic after the other. latency: from just before
//                 publish() to just after take(), one reading of the clock included. cpu: how much of
//                 its core the node uses. publish: from just before publish() to just after it, the
//                 same reading included. All threads of the node are on one core. dropped: the node fell
//                 a whole grant behind, because something else ran on its core.
// bench=wait_call what a call costs that finds a sample waiting: no sleep, no system call.
#include <pthread.h>
#include <sched.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "zc/direct/communication/wait_set.hpp"
#include "zc/direct/direct.hpp"

namespace {

namespace zd = zc::direct;
using Clock  = std::chrono::steady_clock;
using namespace std::chrono_literals;

struct Cfg {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = 64; // the node may fall this far behind
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 64;
  static constexpr std::size_t   kBufferSize  = 256;
};
using Domain = zd::LocalDomain<Cfg>;
using Pub    = Domain::PublisherT;
using Sub    = Domain::SubscriberT;

const zd::Subscriber<Cfg>::Options kSleepy = {zd::Delivery::kQueue, true};

enum class How { kPoll, kThreads, kSet };
constexpr const char *kNames[] = {"poll", "threads", "set"};

[[noreturn]] void fail(const char *what) {
  std::fprintf(stderr, "bench_wait_set: %s\n", what);
  std::exit(1);
}

void pin(int cpu) {
  cpu_set_t cs;
  CPU_ZERO(&cs);
  CPU_SET(cpu, &cs);
  if (::pthread_setaffinity_np(::pthread_self(), sizeof cs, &cs) != 0)
    fail("bad --cpus");
}

double cpu_ns() {
  timespec t{};
  ::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t);
  return static_cast<double>(t.tv_sec) * 1e9 + static_cast<double>(t.tv_nsec);
}

// One thread of the node: its samples' latencies, and the time it computed.
struct Reader {
  std::vector<double> latency;
  double              cpu = 0;

  bool take(Sub &sub) {
    auto s = sub.take();
    if (!s)
      return false;
    const auto   now = Clock::now().time_since_epoch().count();
    std::int64_t sent;
    std::memcpy(&sent, s->data(), sizeof sent);
    latency.push_back(static_cast<double>(now - sent));
    return true;
  }
};

void run(How how, unsigned topics, std::chrono::microseconds period, unsigned samples, const int (&cpus)[2]) {
  std::vector<std::unique_ptr<Domain>> domains;
  for (unsigned t = 0; t < topics; ++t)
    domains.push_back(std::make_unique<Domain>());

  const unsigned           readers = how == How::kThreads ? topics : 1;
  std::vector<Reader>      reader(readers);
  std::vector<std::thread> threads;
  for (unsigned r = 0; r < readers; ++r)
    threads.emplace_back([&, r] {
      pin(cpus[1]);
      reader[r].latency.reserve(samples);
      std::vector<std::unique_ptr<Sub>> subs;
      for (unsigned t = r; t < (how == How::kThreads ? r + 1 : topics); ++t)
        subs.emplace_back(new Sub(domains[t]->subscribe(0, kSleepy)));

      zd::WaitSet<> set;
      for (auto &s : subs)
        if (how == How::kSet && set.add(*s) == set.kNotAdded)
          fail("the set is full");
      while (!std::all_of(subs.begin(), subs.end(), [](auto &s) { return s->refresh() == zd::SubscriberState::kServing; }))
        std::this_thread::yield();

      const double begin = cpu_ns();
      const auto   done  = [&](Sub &s) { return s.state() == zd::SubscriberState::kPublisherGone; };
      if (how == How::kPoll) {
        while (!done(*subs[0]))
          for (auto &s : subs)
            (void)reader[r].take(*s);
      } else if (how == How::kThreads) {
        while (subs[0]->wait_for(2s))
          while (reader[r].take(*subs[0])) {
          }
      } else {
        while (const auto woken = set.wait_for(2s))
          for (unsigned i = 0; i < subs.size(); ++i)
            while (woken.is_ready(i) && reader[r].take(*subs[i])) {
            }
      }
      reader[r].cpu = cpu_ns() - begin;
    });

  pin(cpus[0]);
  Clock::duration     wall{};
  std::vector<double> publish;
  publish.reserve(samples);
  std::uint64_t       dropped = 0;
  {
    std::vector<std::unique_ptr<Pub>> pubs;
    for (auto &d : domains)
      pubs.emplace_back(new Pub(d->publisher()));
    for (auto &p : pubs)
      while (p->serving() == 0)
        p->collect();
    std::this_thread::sleep_for(5ms); // everybody is waiting now

    const auto t0   = Clock::now();
    auto       next = t0;
    for (unsigned i = 0; i < samples; ++i) {
      next += period;
      while (Clock::now() < next) {
      }
      Pub       &pub  = *pubs[i % topics];
      auto       loan = pub.loan();
      const auto now  = Clock::now().time_since_epoch().count();
      std::memcpy(loan.data(), &now, sizeof now);
      (void)pub.publish(std::move(loan), 64);
      publish.push_back(static_cast<double>(Clock::now().time_since_epoch().count() - now));
    }
    std::this_thread::sleep_for(5ms);
    wall = Clock::now() - t0;
    for (auto &p : pubs)
      dropped += p->stats(0).dropped;
  } // the publishers stop, which ends the node
  for (auto &t : threads)
    t.join();

  std::vector<double> all;
  double              cpu = 0;
  for (auto &r : reader) {
    all.insert(all.end(), r.latency.begin(), r.latency.end());
    cpu += r.cpu;
  }
  if (all.empty() || all.size() + dropped != samples)
    fail("samples were lost");
  std::sort(all.begin(), all.end());
  std::sort(publish.begin(), publish.end());
  std::printf("bench=wait impl=zc how=%-7s topics=%u period_us=%-4lld latency_p50_us=%5.1f latency_p99_us=%6.1f "
              "publish_p50_us=%4.1f cpu_percent=%5.1f dropped=%llu\n",
              kNames[static_cast<int>(how)], topics, static_cast<long long>(period.count()), all[all.size() / 2] / 1e3,
              all[all.size() * 99 / 100] / 1e3, publish[publish.size() / 2] / 1e3, 100 * cpu / static_cast<double>(std::chrono::nanoseconds(wall).count()),
              static_cast<unsigned long long>(dropped));
}

template <class F> double best_ns(F &&f) {
  double best = 1e18;
  for (int rep = 0; rep < 9; ++rep) {
    const auto t0 = Clock::now();
    for (int i = 0; i < 20000; ++i)
      f();
    best = std::min(best, std::chrono::duration<double, std::nano>(Clock::now() - t0).count() / 20000);
  }
  return best;
}

void run_call(unsigned topics) {
  std::vector<std::unique_ptr<Domain>> domains;
  std::vector<std::unique_ptr<Pub>>    pubs;
  std::vector<std::unique_ptr<Sub>>    subs;
  zd::WaitSet<>                        set;
  for (unsigned t = 0; t < topics; ++t) {
    domains.push_back(std::make_unique<Domain>());
    pubs.emplace_back(new Pub(domains[t]->publisher()));
    subs.emplace_back(new Sub(domains[t]->subscribe(0, kSleepy)));
    for (int i = 0; i < 3; ++i) {
      pubs[t]->collect();
      subs[t]->refresh();
    }
    (void)set.add(*subs[t]);
  }
  (void)pubs[topics - 1]->publish(pubs[topics - 1]->loan(), 64);

  bool         ok     = true;
  const double by_set = best_ns([&] { ok &= set.wait_for(1s).is_ready(topics - 1); });
  const double by_one = best_ns([&] { ok &= subs[topics - 1]->wait_for(1s); });
  if (!ok)
    fail("the waiting sample was not seen");
  std::printf("bench=wait_call impl=zc topics=%u set_ns=%.1f subscriber_wait_for_ns=%.1f\n", topics, by_set, by_one);
}

} // namespace

int main(int argc, char **argv) {
  int cpus[2] = {0, 1};
  if (argc != 1 && (argc != 3 || std::string(argv[1]) != "--cpus" || std::sscanf(argv[2], "%d,%d", &cpus[0], &cpus[1]) != 2))
    fail("usage: bench_wait_set [--cpus 0,1]");

  for (const unsigned topics : {1u, 3u, 8u})
    for (const auto &[period, samples] : {std::pair{10us, 20000u}, std::pair{100us, 3000u}, std::pair{1000us, 400u}})
      for (const How how : {How::kPoll, How::kThreads, How::kSet})
        run(how, topics, period, samples, cpus);
  pin(cpus[1]);
  for (const unsigned topics : {1u, 3u, 8u, 16u})
    run_call(topics);
  return 0;
}
