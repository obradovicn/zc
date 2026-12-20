// Use case: decide which processes may subscribe, and in which slot.
//
// A TopicServer checks the credentials of every process that connects (SO_PEERCRED). By default it
// admits processes of its own user; Options::allow replaces that rule. A TopicClient may ask for a
// particular slot, or take any free one (kAnySlot). Refusals come back as a Handshake value.
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <thread>

#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

namespace zd = zc::direct;
namespace zp = zc::direct::posix;
using namespace std::chrono_literals;

struct Cfg {
  static constexpr unsigned      kSubscribers = 2;
  static constexpr unsigned      kGrant       = 2;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 2;
  static constexpr std::size_t   kBufferSize  = 64;
};

zp::Handshake subscribe(const std::string &topic, std::uint32_t slot) {
  zp::TopicClient<Cfg>::Options options;
  options.slot = slot; // a slot number, or zp::kAnySlot
  zp::TopicClient<Cfg> client(topic, options);

  if (client.ok())
    std::printf("process %d: subscribed in slot %u\n", ::getpid(), client.slot());
  else
    std::printf("process %d: refused, %s\n", ::getpid(), zp::to_string(client.status()));

  std::fflush(stdout); // the caller ends with _exit(), which does not flush
  return client.status();
}

// The server's rule: only the process whose pid `context` points to may subscribe.
bool only_the_trusted(const ucred &peer, void *context) {
  return peer.pid == *static_cast<const pid_t *>(context);
}

int main() {
  const std::string topic = "/demo/access_" + std::to_string(::getpid());

  const pid_t trusted = ::fork(); // asks for slot 1
  if (trusted == 0)
    ::_exit(subscribe(topic, 1) == zp::Handshake::kOk ? 0 : 1);

  const pid_t stranger = ::fork(); // any slot
  if (stranger == 0)
    ::_exit(subscribe(topic, zp::kAnySlot) == zp::Handshake::kDenied ? 0 : 1);

  pid_t                         allowed = trusted;
  zp::TopicServer<Cfg>::Options options;
  options.allow         = &only_the_trusted;
  options.allow_context = &allowed;

  zp::TopicServer<Cfg> server(topic, options);
  zd::Publisher<Cfg>   pub = server.publisher();

  int trusted_status = -1, stranger_status = -1;
  while (trusted_status < 0 || stranger_status < 0) {
    pub.collect(); // serves the socket every Options::poll_every-th call
    std::this_thread::sleep_for(100us);

    int s = 0;
    if (trusted_status < 0 && ::waitpid(trusted, &s, WNOHANG) == trusted)
      trusted_status = s;
    if (stranger_status < 0 && ::waitpid(stranger, &s, WNOHANG) == stranger)
      stranger_status = s;
  }

  const auto passed = [](int s) { return WIFEXITED(s) && WEXITSTATUS(s) == 0; };
  return passed(trusted_status) && passed(stranger_status) ? 0 : 1;
}
