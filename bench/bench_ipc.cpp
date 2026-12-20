// Cross-process publish/subscribe benchmark of zc::direct.
//
// Two processes: the publisher owns the buffers and a ring per subscriber, the
// subscriber maps them read-only through the topic socket (TopicServer /
// TopicClient), like a separate program would.
//
// One publisher, one subscriber, one topic. The publisher stamps
// CLOCK_MONOTONIC into each sample (the same clock in every process on the
// host); the subscriber computes the one-way latency on receipt.
//
//   bench_ipc [--mode direct] [--size 64] [--period-ns 1000] [--secs 2]
//             [--touch] [--yield] [--cpu-pub 0] [--cpu-sub 1]
//             [--latest]   (the subscriber takes the newest sample only)
// Prints one line of key=value pairs.
//
// Ping-pong mode (--pingpong [--iters N]) measures the same thing, with the same
// loop, as the iceoryx2 benchmark `benchmark-publish-subscribe`: A sends to B, B
// sends back, repeated N times, and each side loans its next sample before it
// waits for the other's (allocation is off the critical path); the reported
// latency is elapsed / (2 * N), the mean half round trip, with no clock reads
// inside the timed loop. A second, shorter pass
// reads the clock around every round trip to get percentiles (these include
// about 2 x 20 ns of clock overhead per round trip). The payload is not written
// unless --touch is given.
#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <new>
#include <optional>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "zc/direct/direct.hpp"
#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

namespace {

constexpr std::size_t   kBuf    = 4096;
constexpr std::size_t   kLatCap = 2000000;
constexpr std::uint64_t kWarmup = 2000;

struct DirCfg {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = 32;
  static constexpr unsigned      kWorking     = 1;
  static constexpr unsigned      kPool        = 64;
  static constexpr std::uint16_t kRing        = 32;
  static constexpr std::size_t   kBufferSize  = kBuf;
};
namespace zd    = zc::direct;
using DirPub    = zd::Publisher<DirCfg>;
using DirSub    = zd::Subscriber<DirCfg>;
using DirServer = zd::posix::TopicServer<DirCfg>;
using DirClient = zd::posix::TopicClient<DirCfg>;

// A publisher without rendezvous: the server is served by hand during setup,
// so the measured loop never polls a socket.
DirPub direct_publisher(DirServer &server) {
  auto o       = server.publisher_options(zd::OnMisuse::kCount);
  o.rendezvous = nullptr;
  return DirPub(server.wiring(), o);
}

// Serves `server` until a subscriber is joined (or 10 s passed).
bool serve_until_joined(DirServer &server, DirPub &pub) {
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (pub.serving() == 0) {
    if (std::chrono::steady_clock::now() > until)
      return false;
    server.serve(pub);
    pub.collect();
    ::usleep(100);
  }
  return true;
}

struct Msg {
  std::uint64_t seq;
  std::uint64_t t_ns;
};

std::uint64_t now_ns() {
  timespec ts;
  ::clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ull +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

void pin(int cpu) {
  if (cpu < 0)
    return;
  cpu_set_t cs;
  CPU_ZERO(&cs);
  CPU_SET(cpu, &cs);
  ::pthread_setaffinity_np(::pthread_self(), sizeof cs, &cs);
}

struct Opts {
  std::string   mode      = "direct";
  std::uint32_t size      = 64;
  std::uint64_t period_ns = 0;
  double        secs      = 2.0;
  bool          touch     = false;
  bool          yield     = false;
  bool          pingpong  = false;
  bool          latest    = false; // direct: the subscriber asks for the newest sample only
  std::uint64_t iters     = 1000000;
  int           cpu_pub = 0, cpu_sub = 1;
};

Opts g;

inline void idle() {
  if (g.yield) {
    ::sched_yield();
  } else {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#else
    asm volatile("" ::: "memory");
#endif
  }
}

// Results and flags shared by all processes of a run (anonymous shared mapping,
// created before fork).
struct Shared {
  std::atomic<int>           sub_ready{0};
  std::atomic<int>           pub_done{0};
  std::atomic<int>           stop{0};
  std::atomic<int>           pp_fail{0};
  std::uint64_t              pp_total_ns = 0;
  std::atomic<std::uint64_t> sent{0};
  std::uint64_t              got = 0, corrupt = 0, out_of_order = 0, n_lat = 0, stride = 1;
  std::uint32_t              lat[kLatCap];
};
Shared *sh = nullptr;

void fill(std::uint8_t *data, std::uint64_t seq) {
  Msg m{seq, now_ns()};
  if (g.touch && g.size > sizeof(Msg))
    std::memset(data + sizeof(Msg), static_cast<int>(seq), g.size - sizeof(Msg));
  std::memcpy(data, &m, sizeof m); // stamped last: the clock reading is as
                                   // close to the publish as possible
}

// ---- subscriber: generic over the endpoint; `data` gives a sample's bytes,
// `done` gives the sample back --------
template <class Ep, class Data, class Done> void consume(Ep &ep, Data data, Done done) {
  std::uint64_t          next = 0, n = 0;
  volatile std::uint64_t sink = 0;
  sh->sub_ready.store(1, std::memory_order_release);

  for (;;) {
    const bool stopping = sh->stop.load(std::memory_order_acquire) != 0;
    auto       s        = ep.take();
    if (!s) {
      if (stopping)
        break; // drained after the stop flag
      idle();
      continue;
    }

    const std::uint64_t t     = now_ns();
    const std::uint8_t *bytes = data(*s);
    Msg                 m;
    std::memcpy(&m, bytes, sizeof m);
    if (g.touch) {
      std::uint64_t x = 0;
      for (std::uint32_t o = 64; o < g.size; o += 64)
        x += bytes[o];
      sink = sink + x;
    }
    if (m.seq < next)
      ++sh->out_of_order;
    next = m.seq + 1;

    if (n >= kWarmup && ((n - kWarmup) % sh->stride) == 0 && sh->n_lat < kLatCap) {
      sh->lat[sh->n_lat++] =
          static_cast<std::uint32_t>(std::min<std::uint64_t>(t - m.t_ns, 0xFFFFFFFFull));
    }
    done(ep, s);
    ++n;
  }
  sh->got = n;
}

// ---- publisher loop: `poll` is called between publishes (a no-op here)
// --------------------------
template <class Loan, class Poll, class Pub> void produce(Poll poll, Pub publish_one) {
  const std::uint64_t t0   = now_ns();
  const std::uint64_t end  = t0 + static_cast<std::uint64_t>(g.secs * 1e9);
  std::uint64_t       next = t0, seq = 0;

  while (now_ns() < end) {
    if (g.period_ns != 0) {
      while (now_ns() < next)
        poll();
      next += g.period_ns;
    }
    poll();
    if (publish_one(seq))
      ++seq;
  }

  sh->sent.store(seq, std::memory_order_relaxed);
  sh->pub_done.store(1, std::memory_order_release);
}

bool wait_flag(const std::atomic<int> &f, double secs) {
  const std::uint64_t until = now_ns() + static_cast<std::uint64_t>(secs * 1e9);
  while (f.load(std::memory_order_acquire) == 0) {
    if (now_ns() > until)
      return false;
    ::usleep(50);
  }
  return true;
}

void settle(const std::function<void()> &poll) {
  const std::uint64_t until = now_ns() + 50000000ull; // let the last samples drain
  while (now_ns() < until)
    poll();
  sh->stop.store(1, std::memory_order_release);
}

// ---------------------------------------------------------------------------------------------------------
// Ping-pong
// ---------------------------------------------------------------------------------------------------------
constexpr std::uint64_t kPPWarmup  = 20000;
constexpr std::uint64_t kPPSamples = 200000;

inline void pp_write(std::uint8_t *d) {
  if (g.touch)
    std::memset(d, 0x5A, g.size);
}
inline void pp_read(const std::uint8_t *d) {
  if (!g.touch)
    return;
  volatile std::uint64_t sink = 0;
  std::uint64_t          x    = 0;
  for (std::uint32_t o = 0; o < g.size; o += 64)
    x += d[o];
  sink = sink + x;
}

// The loop of iceoryx2's benchmark-publish-subscribe: the next sample is loaned
// before waiting for the echo, so allocation is off the critical path.
//   A: loan; repeat { send; loan; wait for B's sample (released at once) }
//   B: repeat { loan; wait for A's sample (released at once); send }
template <class Snd, class Recv, class Poll> bool pp_initiator(Snd &snd, Recv recv, Poll poll) {
  const std::uint64_t hard  = now_ns() + 60000000000ull;
  unsigned            spins = 0;
  auto                loan  = [&]() -> bool {
    while (!snd.prepare()) {
      poll();
      if ((++spins & 4095u) == 0 && now_ns() > hard)
        return false;
    }
    return true;
  };
  auto round = [&]() -> bool {
    snd.fire();
    if (!loan())
      return false;
    while (!recv()) {
      poll();
      if (g.yield)
        ::sched_yield();
      if ((++spins & 4095u) == 0 && now_ns() > hard)
        return false;
    }
    return true;
  };
  if (!loan())
    return false;
  for (std::uint64_t i = 0; i < kPPWarmup; ++i)
    if (!round())
      return false;
  const std::uint64_t t0 = now_ns();
  for (std::uint64_t i = 0; i < g.iters; ++i)
    if (!round())
      return false;
  sh->pp_total_ns        = now_ns() - t0;
  const std::uint64_t n2 = std::min<std::uint64_t>(g.iters, kPPSamples);
  for (std::uint64_t i = 0; i < n2; ++i) {
    const std::uint64_t a = now_ns();
    if (!round())
      return false;
    sh->lat[sh->n_lat++] =
        static_cast<std::uint32_t>(std::min<std::uint64_t>((now_ns() - a) / 2, 0xFFFFFFFFull));
  }
  return true;
}

template <class Snd, class Recv> void pp_responder(Snd &snd, Recv recv) {
  unsigned spins = 0;
  for (;;) {
    while (!snd.prepare())
      if ((++spins & 1023u) == 0 && sh->stop.load(std::memory_order_acquire) != 0)
        return;
    while (!recv()) {
      if (g.yield)
        ::sched_yield();
      if ((++spins & 1023u) == 0 && sh->stop.load(std::memory_order_acquire) != 0)
        return;
    }
    snd.fire();
  }
}

template <class Pub> struct DirectSender {
  Pub               &pub;
  typename Pub::Loan loan{};
  bool               prepare() {
    if (!loan)
      loan = pub.loan();
    if (!loan)
      return false;
    pp_write(loan.data());
    return true;
  }
  void fire() { (void)pub.publish(std::move(loan), g.size); }
};
template <class Sub> auto pp_direct_recv(Sub &sub) {
  return [&sub]() {
    auto s = sub.take();
    if (!s)
      return false;
    pp_read(s->data());
    return true;
  };
}

int run_pingpong() {
  if (g.mode != "direct") {
    std::fprintf(stderr, "unknown mode %s\n", g.mode.c_str());
    return 2;
  }
  int rc = 0;

  {
    // Two topics: A publishes /bench/a2b_<pid>, B publishes /bench/b2a_<pid>.
    // Each process owns the objects of the topic it publishes.
    const std::string a2b = "/bench/a2b_" + std::to_string(::getpid());
    const std::string b2a = "/bench/b2a_" + std::to_string(::getpid());
    const pid_t       b   = ::fork();
    if (b == 0) { // B: publishes on b2a, subscribes to a2b
      pin(g.cpu_sub);
      DirServer server(b2a);
      DirPub    pub = direct_publisher(server);
      DirClient client(a2b, {{}, zd::posix::kAnySlot, std::chrono::seconds(10)});
      if (!server.ok() || !client.ok() || !serve_until_joined(server, pub))
        ::_exit(3);
      sh->sub_ready.store(1, std::memory_order_release);
      {
        DirectSender<DirPub> snd{pub};
        pp_responder(snd, pp_direct_recv(client.subscriber()));
      }
      ::_exit(0);
    }
    pin(g.cpu_pub);
    DirServer server(a2b);
    DirPub    pub = direct_publisher(server);
    if (!server.ok() || !serve_until_joined(server, pub))
      rc = 3;
    std::optional<DirClient> client;
    if (rc == 0) {
      client.emplace(b2a, DirClient::Options{{}, zd::posix::kAnySlot, std::chrono::seconds(10)});
      if (!client->ok() || !wait_flag(sh->sub_ready, 10))
        rc = 3;
    }
    if (rc == 0) {
      auto &sub = client->subscriber();
      for (int i = 0; i < 1000 && sub.refresh() != zd::SubscriberState::kServing; ++i)
        ::usleep(100);
      DirectSender<DirPub> snd{pub};
      if (!pp_initiator(snd, pp_direct_recv(sub), [] {}))
        sh->pp_fail = 1;
    }
    sh->stop.store(1, std::memory_order_release);
    int st = 0;
    ::waitpid(b, &st, 0);
  }

  if (rc != 0 || sh->pp_fail.load() != 0 || sh->pp_total_ns == 0 || sh->n_lat == 0) {
    std::printf("bench=pingpong mode=%s error=%s\n", g.mode.c_str(),
                rc != 0 ? "setup" : "timeout_or_loss");
    return 1;
  }
  std::sort(sh->lat, sh->lat + sh->n_lat);
  const auto pct = [&](double q) {
    return sh->lat[static_cast<std::size_t>(q * static_cast<double>(sh->n_lat - 1))];
  };
  std::printf("bench=pingpong mode=%s size=%u iters=%llu half_rtt_mean_ns=%.1f "
              "p50=%u p99=%u p999=%u\n",
              g.mode.c_str(), g.size, static_cast<unsigned long long>(g.iters),
              static_cast<double>(sh->pp_total_ns) / (2.0 * static_cast<double>(g.iters)), pct(0.5),
              pct(0.99), pct(0.999));
  return 0;
}

} // namespace

int main(int argc, char **argv) {
  for (int i = 1; i < argc; ++i) {
    const std::string a   = argv[i];
    auto              val = [&]() -> const char              *{ return i + 1 < argc ? argv[++i] : "0"; };
    if (a == "--mode")
      g.mode = val();
    else if (a == "--size")
      g.size = static_cast<std::uint32_t>(std::atoi(val()));
    else if (a == "--period-ns")
      g.period_ns = static_cast<std::uint64_t>(std::atoll(val()));
    else if (a == "--secs")
      g.secs = std::atof(val());
    else if (a == "--touch")
      g.touch = true;
    else if (a == "--yield")
      g.yield = true;
    else if (a == "--pingpong")
      g.pingpong = true;
    else if (a == "--latest")
      g.latest = true;
    else if (a == "--iters")
      g.iters = static_cast<std::uint64_t>(std::atoll(val()));
    else if (a == "--cpu-pub")
      g.cpu_pub = std::atoi(val());
    else if (a == "--cpu-sub")
      g.cpu_sub = std::atoi(val());
  }
  g.size = std::max<std::uint32_t>(g.size, sizeof(Msg));
  g.size = std::min<std::uint32_t>(g.size, static_cast<std::uint32_t>(kBuf));

  if (g.mode != "direct") {
    std::fprintf(stderr, "unknown mode %s\n", g.mode.c_str());
    return 2;
  }

  void *m =
      ::mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  if (m == MAP_FAILED)
    return 2;
  sh               = new (m) Shared();
  const double est = (g.period_ns ? 1e9 / static_cast<double>(g.period_ns) : 6e6) * g.secs;
  sh->stride       = std::max<std::uint64_t>(
      1, static_cast<std::uint64_t>(est / static_cast<double>(kLatCap)) + 1);

  if (g.pingpong)
    return run_pingpong();

  std::uint64_t dropped = 0;
  int           rc      = 0;

  {
    // Fork first: the subscriber inherits nothing and maps the publisher's
    // objects read-only through the topic socket, like a separate program.
    const std::string topic = "/bench/stream_" + std::to_string(::getpid());
    const pid_t       sub   = ::fork();
    if (sub == 0) {
      pin(g.cpu_sub);
      DirSub::Options so;
      so.delivery = g.latest ? zd::Delivery::kLatest : zd::Delivery::kQueue;
      DirClient client(topic, {so, zd::posix::kAnySlot, std::chrono::seconds(10)});
      if (!client.ok())
        ::_exit(3);
      auto &s = client.subscriber();
      for (int i = 0; i < 10000 && s.refresh() != zd::SubscriberState::kServing; ++i)
        ::usleep(100);
      consume(
          s, [](const DirSub::Sample &x) { return x.data(); },
          [](DirSub &, std::optional<DirSub::Sample> &x) { x.reset(); });
      ::_exit(0);
    }
    pin(g.cpu_pub);
    DirServer server(topic);
    DirPub    pub = direct_publisher(server);
    if (!server.ok() || !serve_until_joined(server, pub) || !wait_flag(sh->sub_ready, 10))
      rc = 3;
    if (rc == 0) {
      produce<int>([] {},
                   [&](std::uint64_t seq) {
                     auto l = pub.loan();
                     if (!l)
                       return false;
                     fill(l.data(), seq);
                     (void)pub.publish(std::move(l), g.size);
                     return true;
                   });
      settle([] {});
    }
    int st = 0;
    ::waitpid(sub, &st, 0);
    pub.collect();
    dropped = pub.stats(0).dropped + pub.stats(0).superseded;
  }

  if (rc != 0 || sh->n_lat == 0) {
    std::printf("mode=%s error=no_samples\n", g.mode.c_str());
    return 1;
  }

  std::sort(sh->lat, sh->lat + sh->n_lat);
  const auto pct = [&](double p) {
    return sh->lat[static_cast<std::size_t>(p * static_cast<double>(sh->n_lat - 1))];
  };
  const std::uint64_t sent = sh->sent.load();
  std::printf("mode=%s delivery=%s size=%u period_ns=%llu sent=%llu got=%llu dropped_pct=%.2f "
              "rate_mmsg=%.3f p50=%u p99=%u p999=%u ooo=%llu\n",
              g.mode.c_str(), g.latest ? "latest" : "queue", g.size,
              static_cast<unsigned long long>(g.period_ns), static_cast<unsigned long long>(sent),
              static_cast<unsigned long long>(sh->got),
              sent ? 100.0 * static_cast<double>(dropped) / static_cast<double>(sent) : 0.0,
              static_cast<double>(sh->got) / g.secs / 1e6, pct(0.5), pct(0.99), pct(0.999),
              static_cast<unsigned long long>(sh->out_of_order));
  return 0;
}
