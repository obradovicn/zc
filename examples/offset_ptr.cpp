// A sample with pointers inside, between two processes: a robot is a tree of parts, and every part has an
// outline of any number of points. All of it is built in the loan and read in place.
//
// Plain pointers would crash the reader: it has the buffers at another address. OffsetPtr says how far from
// the start of the sample the target is. The reader is forked before the topic exists, so it shares nothing
// with the publisher but the samples.
//
//   g++ -std=c++17 -O2 -Iinclude examples/offset_ptr.cpp -o offset_ptr -pthread
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <utility>

#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"
#include "zc/idl/offset_ptr.hpp"

namespace {

namespace zd = zc::direct;
namespace zp = zc::direct::posix;
using namespace zc::idl;
using namespace std::chrono_literals;

struct Cfg {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = 2;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 2;
  static constexpr std::size_t   kBufferSize  = 4096; // the largest robot, with everything it points to
};

// ---- the data: no pointers, only distances

struct Point {
  float x, y;
};

struct Part {
  Text<16>         name;
  OffsetPtr<Point> outline;  // any number
  OffsetPtr<Part>  children; // any number
};

struct Robot {
  std::uint64_t   stamp_ns;
  OffsetPtr<Part> parts;
};

// ---- writing: make() finds room in the loan and sets the pointer

bool add_square(SampleWriter &out, Part &part, float size) {
  Point *p = out.make(part.outline, 4);
  if (p == nullptr)
    return false;
  p[0] = {0, 0};
  p[1] = {size, 0};
  p[2] = {size, size};
  p[3] = {0, size};
  return true;
}

template <class Pub> bool send_robot(Pub &pub, std::uint64_t stamp_ns) {
  auto         loan = pub.loan();
  SampleWriter out(loan.data(), loan.capacity());

  Robot *robot = out.root<Robot>();
  Part  *body  = robot ? out.make(robot->parts) : nullptr;
  Part  *arms  = body ? out.make(body->children, 2) : nullptr;
  Part  *hand  = arms ? out.make(arms[0].children) : nullptr;
  if (hand == nullptr)
    return false; // too large for the buffer, or no buffer: the loan goes back by itself

  robot->stamp_ns = stamp_ns;
  const bool named = body->name.assign("body") && arms[0].name.assign("left arm") &&
                     arms[1].name.assign("right arm") && hand->name.assign("hand");
  const bool drawn = add_square(out, *body, 2) && add_square(out, *hand, 0.5f); // the arms have none
  return named && drawn && bool(pub.publish(std::move(loan), out.size()));
}

// ---- reading: the reader follows the pointers and checks each one

template <class Sample> bool print_robot(const Sample &s) {
  SampleReader in(s);
  const Robot *robot = in.root<Robot>();
  if (robot == nullptr)
    return false;

  std::printf("robot at %llu ns, %u bytes\n", static_cast<unsigned long long>(robot->stamp_ns),
              s.size());
  in.walk(robot->parts, &Part::children, [&](const Part &part, unsigned depth) {
    const auto name = part.name.view();
    std::printf("  %*s%.*s: %zu points\n", static_cast<int>(depth) * 2, "",
                static_cast<int>(name.size()), name.data(), in.view(part.outline).size());
  });
  return in.ok(); // false: something led out of the sample, or in a circle
}

int reader(const std::string &topic) {
  zp::TopicClient<Cfg> client(topic, {{}, 0, 10s});
  if (!client.ok()) {
    std::fprintf(stderr, "reader: %s\n", zp::to_string(client.status()));
    return 2;
  }
  while (client.publisher_alive())
    if (auto s = client.subscriber().take())
      return print_robot(*s) ? 0 : 1;
  return 3;
}

} // namespace

int main() {
  const std::string topic = "/demo/robot" + std::to_string(::getpid());

  const pid_t child = ::fork();
  if (child < 0)
    return 1;
  if (child == 0) {
    const int code = reader(topic);
    std::fflush(stdout);
    ::_exit(code);
  }

  zp::TopicServer<Cfg>::Options options;
  options.poll_every = 1; // look for the reader at every call: there is nothing else to do
  zp::TopicServer<Cfg> server(topic, options);
  zd::Publisher<Cfg>   pub(server.wiring(), server.publisher_options());

  int  status = 0;
  bool sent   = false;
  while (::waitpid(child, &status, WNOHANG) == 0) {
    pub.collect();
    if (!sent && pub.serving() != 0)
      sent = send_robot(pub, 42);
    ::usleep(200);
  }
  const bool ok = sent && WIFEXITED(status) && WEXITSTATUS(status) == 0;
  std::printf("%s\n", ok ? "ok" : "FAILED");
  return ok ? 0 : 1;
}
