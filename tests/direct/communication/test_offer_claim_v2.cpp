// Latest delivery without a mailbox (include_v2/), under fire: the publisher replaces offers as fast as it
// can while the subscribers claim them. SlotTx::settle_offer() says why this works; here it has to.
//
// The publisher sends a burst and is then quiet until every subscriber has the last sample that was delivered
// to it. So a claim that both sides give up is found (nothing comes), and so is a sample that both sides think
// is theirs (it changes while it is read).
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <new>
#include <optional>
#include <string>
#include <thread>

#include "direct/support.hpp"
#include "testing.hpp"
#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

using namespace zt::direct;
using namespace std::chrono_literals;
using Clock  = std::chrono::steady_clock;
namespace px = zc::direct::posix;

namespace {

template <unsigned kGrantOfEach> struct Two {
  static constexpr unsigned      kSubscribers = 2;
  static constexpr unsigned      kGrant       = kGrantOfEach;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 4;
  static constexpr std::size_t   kBufferSize  = 128;
};

using Data =
    std::array<std::uint32_t, 32>; // the same number everywhere, or somebody wrote it meanwhile

// The number in a sample; 0 when it is not whole.
template <class S> std::uint32_t whole(const S &sample) {
  Data x;
  std::memcpy(x.data(), sample.data(), sizeof x);
  for (std::uint32_t v : x)
    if (v != x[0])
      return 0;
  return sample.seq() == x[0] ? x[0] : 0;
}

// What the test and its subscribers tell each other; also between processes.
struct Progress {
  std::atomic<std::uint32_t> reached[2];
  std::atomic<std::uint32_t> errors;
  std::atomic<bool>          stop;
};

// Takes samples until told to stop and keeps the last `keep`: they must not change either.
template <class Sub> void read(Sub &sub, unsigned index, unsigned keep, bool sleeps, Progress &p) {
  // It keeps less than its grant, or nothing new would wake it.
  std::array<std::optional<typename Sub::Sample>, 2> kept;

  std::uint32_t last = 0;
  for (unsigned at = 0; !p.stop.load(std::memory_order_acquire);) {
    if (sleeps && !sub.wait_for(20s)) { // a lost wake-up is found long before
      ++p.errors;
      return;
    }
    if (at % 3 == 0)
      kept[at % keep].reset(); // sometimes before the next one, sometimes after it

    auto s = sub.take();
    if (!s)
      continue;

    const std::uint32_t v = whole(*s);
    if (v <= last)
      ++p.errors;
    last              = v;
    kept[at++ % keep] = std::move(s);
    for (auto &k : kept)
      if (k && whole(*k) == 0)
        ++p.errors;

    p.reached[index].store(last, std::memory_order_release);
  }
}

bool until_reached(const Progress &p, unsigned index, std::uint32_t due) {
  const auto end = Clock::now() + 5s;
  while (p.reached[index].load(std::memory_order_acquire) < due) {
    if (Clock::now() > end)
      return false;
    std::this_thread::yield();
  }
  return true;
}

// Serves both subscribers for `time`, then lets them go.
template <class Pub> void rush(Pub &pub, Progress &p, std::chrono::milliseconds time) {
  std::uint32_t n    = 0;
  const auto    next = [&] {
    auto loan = pub.loan();
    ZT_CHECK(bool(loan)); // the publisher is never without a buffer

    Data x;
    x.fill(++n);
    std::memcpy(loan.data(), x.data(), sizeof x);
    (void)pub.publish(std::move(loan), sizeof x);
  };

  const auto patience = Clock::now() + 5s;
  while (pub.serving() != Pub::kEveryone && Clock::now() < patience)
    pub.collect();
  ZT_CHECK(pub.serving() == Pub::kEveryone);

  bool       lost = false;
  const auto end  = Clock::now() + time;
  for (unsigned burst = 0; !lost && Clock::now() < end; ++burst) {
    std::uint32_t due[2] = {0, 0};
    for (unsigned i = 0; i <= burst * 7 % 23; ++i) {
      const std::uint64_t before[2] = {pub.stats(0).delivered, pub.stats(1).delivered};
      next();
      for (unsigned c : {0u, 1u})
        if (pub.stats(c).delivered != before[c])
          due[c] = n; // else its grant was full
    }

    for (unsigned c : {0u, 1u})
      lost = lost || !until_reached(p, c, due[c]);
    ZT_CHECK(pub.check_invariants());
  }
  ZT_CHECK(!lost);

  p.stop.store(true, std::memory_order_release);
  for (const auto until = Clock::now() + 5s; pub.serving() != 0 && Clock::now() < until;) {
    next(); // wakes those who sleep
    std::this_thread::sleep_for(1ms);
  }
  ZT_CHECK(pub.serving() == 0 && p.errors.load() == 0);
  ZT_CHECK(pub.held(0) == 0 && pub.held(1) == 0 && pub.check_invariants());
}

template <unsigned kGrant> void threads(unsigned keep, bool sleeps) {
  using Cfg = Two<kGrant>;
  LocalDomain<Cfg> d("/test/offer_claim");
  auto             pub = d.publisher(OnMisuse::kCount);
  Progress         p{};

  const auto subscriber = [&](unsigned index) {
    auto sub = d.subscribe(index, {Delivery::kLatest, sleeps});
    read(sub, index, keep, sleeps, p);
  };
  std::thread first(subscriber, 0u), second(subscriber, 1u);
  rush(pub, p, 400ms);
  first.join();
  second.join();
}

template <unsigned kGrant> void processes(unsigned keep, bool sleeps) {
  using Cfg = Two<kGrant>;
  const std::string topic =
      "/test/offer_claim_" + std::to_string(::getpid()) + (sleeps ? "_sleeps" : "_polls");

  void *shared =
      ::mmap(nullptr, sizeof(Progress), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  ZT_CHECK(shared != MAP_FAILED);
  if (shared == MAP_FAILED)
    return;
  auto &p = *new (shared) Progress{};

  pid_t children[2];
  for (unsigned index : {0u, 1u}) {
    children[index] = ::fork();
    if (children[index] != 0)
      continue;

    typename px::TopicClient<Cfg>::Options o;
    o.subscriber = {Delivery::kLatest, sleeps};
    o.slot       = index;
    int result   = 2;
    {
      px::TopicClient<Cfg> client(topic, o);
      if (client.ok()) {
        read(client.subscriber(), index, keep, sleeps, p);
        result = 0;
      }
    }
    ::_exit(result);
  }

  {
    px::TopicServer<Cfg> server(topic);
    auto                 pub = server.publisher(OnMisuse::kCount);
    rush(pub, p, 400ms);
  }
  for (pid_t child : children) {
    int status = 0;
    ZT_CHECK(::waitpid(child, &status, 0) == child);
    ZT_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  }
  ::munmap(shared, sizeof(Progress));
}

} // namespace

ZT_TEST(offer_claim_v2_threads_that_poll_miss_nothing_and_read_whole_samples) {
  threads<2>(1, false);
  threads<3>(2, false);
}

ZT_TEST(offer_claim_v2_threads_that_sleep_are_always_woken) {
  threads<2>(1, true); // a full grant while a claim is decided: SlotTx::Outcome::kSettled
  threads<3>(2, true);
}

ZT_TEST(offer_claim_v2_processes_that_poll_miss_nothing_and_read_whole_samples) {
  processes<2>(1, false);
  processes<3>(2, false);
}

ZT_TEST(offer_claim_v2_processes_that_sleep_are_always_woken) {
  processes<2>(1, true);
  processes<3>(2, true);
}
