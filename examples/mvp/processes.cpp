// Use case: publisher and subscriber in different processes.
//
// The publisher process runs a TopicServer: it creates the topic's objects as sealed memfds and
// listens on the topic's abstract UNIX socket. A subscriber process connects with a TopicClient,
// receives the objects as file descriptors and maps the publisher's memory read-only. Here the
// subscriber is a forked child; in practice it is another program that knows the topic name.
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>

#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

namespace zd = zc::direct;
namespace zp = zc::direct::posix;
using namespace std::chrono_literals;

struct Cfg {
  static constexpr unsigned      kSubscribers = 2;
  static constexpr unsigned      kGrant       = 8;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 8;
  static constexpr std::size_t   kBufferSize  = 128;
};

int subscriber_process(const std::string &topic) {
  zp::TopicClient<Cfg> client(topic); // waits up to 2 s for the publisher
  if (!client.ok()) {
    std::printf("subscriber: %s\n", zp::to_string(client.status()));
    return 2;
  }

  zd::Subscriber<Cfg> &sub      = client.subscriber();
  std::uint32_t        last     = 0;
  bool                 in_order = true;

  for (;;) {
    if (auto sample = sub.take()) { // read in place, through a read-only mapping
      std::uint32_t value = 0;
      std::memcpy(&value, sample->data(), sizeof value);
      in_order = in_order && value > last;
      last     = value;
    } else if (!client.publisher_alive()) {
      break; // the publisher process ended, and everything it sent was taken
    } else {
      std::this_thread::yield();
    }
  }

  std::printf("subscriber process: last sample %u, %llu skipped\n", last,
              static_cast<unsigned long long>(sub.stats().skipped));
  return in_order && last > 0 ? 0 : 1;
}

int main() {
  const std::string topic = "/demo/process_" + std::to_string(::getpid()); // unique per run

  const pid_t child = ::fork();
  if (child == 0) {
    const int result = subscriber_process(topic);
    std::fflush(stdout); // _exit() does not flush
    ::_exit(result);
  }

  {
    zp::TopicServer<Cfg> server(topic); // sealed memfds + the topic's socket
    if (!server.ok()) {
      std::printf("publisher: %s\n", server.error().c_str());
      return 1;
    }

    zd::Publisher<Cfg> pub = server.publisher(); // collect() also serves the socket
    while (pub.serving() == 0)
      pub.collect();

    for (std::uint32_t i = 1; i <= 1000; ++i) {
      auto loan = pub.loan();
      std::memcpy(loan.data(), &i, sizeof i);
      (void)pub.publish(std::move(loan), sizeof i);
      std::this_thread::sleep_for(10us);
    }
  } // the publisher stops: the subscriber takes what is left, then sees it gone

  int status = 0;
  ::waitpid(child, &status, 0);
  return WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 1;
}
