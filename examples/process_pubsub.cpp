// Publish/subscribe between processes over one direct topic: no hub process,
// no routing step. The parent publishes; each child subscribes with a
// TopicClient and reads the parent's buffers in place, mapped read-only.
//
//   slot 0  reader     checks every sample until the last one
//   slot 1  crasher    takes its whole grant, then is killed holding it
//           successor  starts once that slot is free again, and joins it
//   slot 2  vandal     writes into a sample: the MMU stops it
//
// The publisher learns of each death through a pidfd it took from the socket:
// a verified proof that the process is gone, so only then does it take the
// pinned buffers back. The children are forked before the topic exists: they
// inherit no mapping and meet the publisher through its socket only, like
// separate programs.
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

namespace {

namespace zd = zc::direct;
namespace zp = zc::direct::posix;

struct Cfg {
  static constexpr unsigned      kSubscribers = 3;
  static constexpr unsigned      kGrant       = 4;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 8;
  static constexpr std::size_t   kBufferSize  = 512;
};
using Client = zp::TopicClient<Cfg>;
using Sample = zd::Subscriber<Cfg>::Sample;

constexpr std::uint64_t kSamples      = 3000;
constexpr int           kStoppedByMmu = 77;

struct Message {
  std::uint64_t n; // 1, 2, 3, ...
  std::uint8_t  body[96];
  std::uint64_t check;
};

std::uint64_t check_of(const Message &m) {
  std::uint64_t h = m.n * 0x9E3779B97F4A7C15ull;
  for (std::uint8_t b : m.body)
    h = (h ^ b) * 1099511628211ull;
  return h;
}

Client::Options in_slot(std::uint32_t slot) {
  return Client::Options{{}, slot, std::chrono::seconds(10)};
}

// Reads until sample kSamples (or the publisher is gone). Exit code: 0 all
// intact and in order, 1 damaged or out of order, 2 not subscribed, 3 nothing.
int read_to_the_end(const std::string &topic, std::uint32_t slot) {
  Client client(topic, in_slot(slot));
  if (!client.ok()) {
    std::fprintf(stderr, "slot %u: %s\n", slot, zp::to_string(client.status()));
    return 2;
  }

  auto         &sub      = client.subscriber();
  std::uint64_t received = 0, bad = 0, last = 0;

  while (last < kSamples) {
    if (auto s = sub.take()) {
      Message m{};
      std::memcpy(&m, s->data(), sizeof m);
      bad += s->size() != sizeof m || m.check != check_of(m) || m.n <= last;
      last = m.n;
      ++received;
    } else if (!client.publisher_alive()) {
      break;
    } else {
      std::this_thread::yield();
    }
  }

  return bad != 0 ? 1 : received == 0 ? 3 : 0;
}

[[noreturn]] void crash_holding_the_grant(const std::string &topic) {
  Client client(topic, in_slot(1));
  if (!client.ok())
    ::_exit(2);

  std::vector<Sample> held;
  while (held.size() < Cfg::kGrant) {
    if (auto s = client.subscriber().take())
      held.push_back(std::move(*s));
  }

  ::kill(::getpid(), SIGKILL);
  ::_exit(4);
}

[[noreturn]] void write_into_a_sample(const std::string &topic) {
  const rlimit no_core{0, 0};
  ::setrlimit(RLIMIT_CORE, &no_core);

  struct sigaction sa {};
  sa.sa_handler = [](int) { ::_exit(kStoppedByMmu); };
  ::sigaction(SIGSEGV, &sa, nullptr);

  Client client(topic, in_slot(2));
  if (!client.ok())
    ::_exit(2);

  for (;;) {
    if (auto s = client.subscriber().take())
      *const_cast<volatile std::uint8_t *>(s->data()) = 0xFF; // read-only mapping
  }
}

int exit_code(int status) {
  return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}
int signal_of(int status) {
  return WIFSIGNALED(status) ? WTERMSIG(status) : 0;
}

} // namespace

int main() {
  const std::string topic = "/demo/ipc_" + std::to_string(::getpid());
  int               go[2];
  if (::pipe(go) != 0)
    return 1;

  const pid_t reader = ::fork();
  if (reader == 0)
    ::_exit(read_to_the_end(topic, 0));

  const pid_t crasher = ::fork();
  if (crasher == 0)
    crash_holding_the_grant(topic);

  const pid_t vandal = ::fork();
  if (vandal == 0)
    write_into_a_sample(topic);

  const pid_t successor = ::fork();
  if (successor == 0) {
    char c = 0;
    ::close(go[1]);
    const bool started = ::read(go[0], &c, 1) == 1; // until slot 1 is free
    ::_exit(started ? read_to_the_end(topic, 1) : 2);
  }

  ::close(go[0]);

  zp::TopicServer<Cfg> server(topic);
  if (!server.ok()) {
    std::fprintf(stderr, "%s\n", server.error().c_str());
    for (pid_t p : {reader, crasher, vandal, successor})
      ::kill(p, SIGKILL);
    return 1;
  }

  auto       pub      = server.publisher();
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
  const auto in_time  = [&] { return std::chrono::steady_clock::now() < deadline; };

  while (pub.serving() != 0b111 && in_time()) { // the first three joined
    pub.collect();
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }

  unsigned held_by_crasher   = 0;
  bool     successor_started = false;
  int      reader_status = 0, successor_status = 0;
  bool     reader_done = false, successor_done = false;

  for (std::uint64_t n = 1; !(reader_done && successor_done) && in_time(); ++n) {
    if (auto loan = pub.loan()) {
      Message m{n, {}, 0};
      std::memset(m.body, static_cast<int>(n & 0xFF), sizeof m.body);
      m.check = check_of(m);
      std::memcpy(loan.data(), &m, sizeof m);
      (void)pub.publish(std::move(loan), sizeof m);
    }

    if (!successor_started) {
      if (!pub.slot_free(1)) {
        held_by_crasher = std::max(held_by_crasher, pub.held(1));
      } else if (pub.stats(1).incarnations == 1) { // the crasher's slot was reset
        successor_started = ::write(go[1], "g", 1) == 1;
      }
    }

    reader_done = reader_done || ::waitpid(reader, &reader_status, WNOHANG) == reader;
    successor_done =
        successor_done || ::waitpid(successor, &successor_status, WNOHANG) == successor;
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  ::close(go[1]);

  int crasher_status = 0, vandal_status = 0;
  ::waitpid(crasher, &crasher_status, 0);
  ::waitpid(vandal, &vandal_status, 0);
  if (!reader_done)
    ::waitpid(reader, &reader_status, 0);
  if (!successor_done)
    ::waitpid(successor, &successor_status, 0);

  while (pub.serving() != 0 && in_time()) { // the last two leave
    pub.collect();
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  for (int i = 0; i < 200; ++i) // the server notices every exit
    pub.collect();

  std::printf("slot 0 reader:    exit %d\n", exit_code(reader_status));
  std::printf("slot 1 crasher:   killed by signal %d holding %u buffers; slot reset on "
              "proof of death\n",
              signal_of(crasher_status), held_by_crasher);
  std::printf("slot 1 successor: exit %d (incarnation %u)\n", exit_code(successor_status),
              pub.stats(1).incarnations);
  std::printf("slot 2 vandal:    %s\n", exit_code(vandal_status) == kStoppedByMmu
                                            ? "stopped by the MMU writing into a sample"
                                            : "NOT STOPPED");
  std::printf("buffers free:     %zu of %u\n", pub.free_buffers(), zd::Traits<Cfg>::kPool);

  const bool ok = exit_code(reader_status) == 0 && signal_of(crasher_status) == SIGKILL &&
                  held_by_crasher == Cfg::kGrant && exit_code(successor_status) == 0 &&
                  pub.stats(1).incarnations == 2 && exit_code(vandal_status) == kStoppedByMmu &&
                  pub.check_invariants() && pub.free_buffers() == zd::Traits<Cfg>::kPool;
  std::printf("%s\n", ok ? "ok" : "FAILED");
  return ok ? 0 : 1;
}
