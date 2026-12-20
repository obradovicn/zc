// Use case: a subscriber process crashes while it holds samples.
//
// The publisher never takes buffers back from a subscriber that might still read them: that would
// change data under a reader that is merely slow. It takes them back once it holds a proof that
// the subscriber's process is gone. The TopicServer took a pidfd of each subscriber process from
// its socket; a pidfd becomes readable when the process exits, with no pid-reuse race. The slot is
// then reset, its buffers come back, and a successor can join it.
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <optional>
#include <string>
#include <thread>

#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

namespace zd = zc::direct;
namespace zp = zc::direct::posix;
using namespace std::chrono_literals;

struct Cfg {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = 2;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 2;
  static constexpr std::size_t   kBufferSize  = 64;
};

[[noreturn]] void crash_while_holding(const std::string &topic) {
  zp::TopicClient<Cfg> client(topic);
  if (!client.ok())
    ::_exit(2);

  std::optional<zd::Subscriber<Cfg>::Sample> held[Cfg::kGrant];
  for (auto &sample : held)
    while (!(sample = client.subscriber().take()))
      std::this_thread::yield();

  ::kill(::getpid(), SIGKILL); // dies holding its whole grant, and never leaves
  ::_exit(1);
}

int read_one(const std::string &topic) {
  zp::TopicClient<Cfg> client(topic);
  return client.ok() && client.subscriber().wait_for(2s) && client.subscriber().take() ? 0 : 1;
}

void publish(zd::Publisher<Cfg> &pub) {
  pub.collect(); // also serves the socket, and checks the subscribers' pidfds
  if (auto loan = pub.loan()) {
    std::memset(loan.data(), 1, 8);
    (void)pub.publish(std::move(loan), 8);
  }
  std::this_thread::sleep_for(100us);
}

int main() {
  const std::string topic = "/demo/crash_" + std::to_string(::getpid());

  const pid_t crasher = ::fork();
  if (crasher == 0)
    crash_while_holding(topic);

  zp::TopicServer<Cfg> server(topic);
  zd::Publisher<Cfg>   pub = server.publisher();

  int      status = 0;
  unsigned held   = 0;
  while (::waitpid(crasher, &status, WNOHANG) != crasher) { // publish until it is dead
    publish(pub);
    held = pub.held(0) > held ? pub.held(0) : held;
  }

  while (!pub.slot_free(0)) // the pidfd proves the death: the slot is reset
    pub.collect();
  std::printf("crasher killed holding %u buffers; slot reset, %zu of %u buffers free\n", held,
              pub.free_buffers(), zd::Traits<Cfg>::kPool);

  const pid_t successor = ::fork();
  if (successor == 0)
    ::_exit(read_one(topic));

  while (::waitpid(successor, &status, WNOHANG) != successor)
    publish(pub);

  const bool read = WIFEXITED(status) && WEXITSTATUS(status) == 0;
  std::printf("successor read a sample: %s (slot 0, incarnation %u)\n", read ? "yes" : "no",
              pub.stats(0).incarnations);
  return held == Cfg::kGrant && read && pub.stats(0).incarnations == 2 ? 0 : 1;
}
