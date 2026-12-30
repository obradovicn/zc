// A small self-driving car: 11 processes, 11 topics, driven in five situations.
//
//   bench_car normal|busy|nice|hang|crash [SECONDS, default 3]
//
//   process        wakes up for                 sends
//   camera         30 times a second            image, 6.2 MB
//   lidar          10 times a second            points, 90,000 to 120,000 of them, up to 1.9 MB
//   vehicle        its sensors' rates           imu 1000/s, wheels 500/s, radar 20/s, gnss 10/s
//   detector       image                        objects: finds the bright spot in the image, 5 ms of work
//   ground_filter  points                       obstacles: the points above the ground, 2 ms
//   localization   imu, wheels, gnss            pose, 1000/s, 20 us
//   planner        objects, obstacles           trajectory, 1 ms; reads the latest pose and radar
//   controller     1000 times a second          command, 20 us; reads the latest pose and trajectory
//   actuator       command                      nothing: here the paths through the car end
//   recorder       all 11 topics                nothing: copies every sample, as for a log file
//   viewer         10 times a second            nothing: looks at the latest image and objects
//
//   normal   only the car runs
//   busy     and one endless loop for every processor, as when something big is being compiled
//   nice     as busy, but the loops run at the lowest priority, as with nice -n 19
//   hang     the recorder does nothing for 300 ms, once a second, as when its disk is slow
//   crash    the recorder is killed (SIGKILL) after a second and started again at once
//
// What is measured, as lists of nanoseconds for the samples sent in the measured time:
//
//   camera_to_motor   from taking the image to the first command that is based on it
//   camera_handover   the part of it spent on handing samples over: from just before publish() to just after
//                     take(), for image, objects and command. (The trajectory waits for the controller's tick.)
//   imu_to_motor, imu_handover    the same for the motion sensor: imu and command
//   after_tick        when a command arrives, counted from the controller's planned start
//   hop_TOPIC         one hand-over
//   send_imu          a whole loan() and publish(), to see whether a reader's crash disturbs a writer
//   complete          from the recorder's start until it has a sample of every topic
//
// and lost and damaged samples of each reader, the processor time of every process, and the shared memory in
// use. All delays include readings of the clock. Work is given in processor time, so that it is the same with
// every library and compiler. Every process has one thread and sleeps in a WaitSet or on a timer; none is
// bound to a processor.
//
// analysis/iceoryx2/iceoryx2_car.rs is the same car with iceoryx2, bench/run_car.py runs both and prints
// tables. Needs include_v2/'s WaitSet; tests/ledger_v2 builds it on the original library and on v2.
#include <fcntl.h>
#include <signal.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "zc/direct/communication/wait_set.hpp"
#include "zc/direct/direct.hpp"
#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

namespace {

namespace zd = zc::direct;
using u64    = std::uint64_t;

constexpr u64 kUs = 1000, kMs = 1000 * kUs, kSecond = 1000 * kMs;

// ---- the types. Every sample ends with its number again, so a torn one is noticed.

struct Head {
  u64 seq, sent_ns;
  u64 origin_ns;   // when the sensor measured what this is based on
  u64 handover_ns; // spent on handing over since then
};

constexpr std::uint32_t kWidth = 1920, kHeight = 1080, kSpot = 32;
constexpr u64           kMostPoints = 120000, kFewestPoints = 90000;

struct Image { Head head; std::uint32_t width, height; u64 stride; std::uint8_t pixels[kWidth * kHeight * 3]; u64 tail; };
struct Point { float x, y, z, intensity; };
struct Points { Head head; u64 count; Point point[kMostPoints]; u64 tail; };
struct Imu { Head head; double accel[3], gyro[3]; u64 tail; };
struct Wheels { Head head; double speed[4]; u64 tail; };
struct RadarTarget { double range, azimuth, speed, cross_section; };
struct Radar { Head head; u64 count; RadarTarget target[64]; u64 tail; };
struct Gnss { Head head; double position[3], covariance[9]; u64 tail; };
struct Object { double position[3], size[3], speed, heading; };
struct Objects { Head head; u64 image, count; Object object[128]; u64 tail; };
struct Obstacles { Head head; u64 count; Point point[kMostPoints]; u64 tail; };
struct Pose { Head head; double position[3], orientation[4], velocity[6], covariance[36]; u64 tail; };
struct TrajectoryPoint { double x, y, heading, speed, time; };
struct Trajectory { Head head; u64 image, count; TrajectoryPoint point[100]; u64 tail; };
struct Command { Head head; u64 tick_ns, image, camera_origin_ns, camera_handover_ns; double steering, brake, throttle; u64 tail; };

// Readers of a topic, how many samples each may have waiting or in use, and how often its publisher looks
// for processes that come or go: at every sample on slow topics, else at every 64th.
template <class T> struct Of;
#define TOPIC(type, name, readers, each, look)                                                                         \
  template <> struct Of<type> {                                                                                        \
    static constexpr const char *kName        = name;                                                                  \
    static constexpr unsigned    kSubscribers = readers, kGrant = each, kPollEvery = look;                             \
  };
TOPIC(Image, "image", 3, 4, 1)
TOPIC(Points, "points", 2, 4, 1)
TOPIC(Imu, "imu", 2, 32, 64)
TOPIC(Wheels, "wheels", 2, 32, 64)
TOPIC(Radar, "radar", 2, 8, 1)
TOPIC(Gnss, "gnss", 2, 8, 1)
TOPIC(Objects, "objects", 3, 8, 1)
TOPIC(Obstacles, "obstacles", 2, 4, 1)
TOPIC(Pose, "pose", 3, 32, 64)
TOPIC(Trajectory, "trajectory", 2, 8, 1)
TOPIC(Command, "command", 2, 32, 64)
#undef TOPIC

template <class T> struct Cfg {
  static constexpr unsigned      kSubscribers = Of<T>::kSubscribers;
  static constexpr unsigned      kGrant       = Of<T>::kGrant;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = Of<T>::kGrant;
  static constexpr std::size_t   kBufferSize  = (sizeof(T) + 63) / 64 * 64;
};

// ---- helpers

[[noreturn]] void fail(const std::string &what) {
  std::fprintf(stderr, "bench_car: %s\n", what.c_str());
  std::_Exit(1);
}

u64 now_ns(clockid_t clock = CLOCK_MONOTONIC) {
  timespec t{};
  ::clock_gettime(clock, &t);
  return static_cast<u64>(t.tv_sec) * kSecond + static_cast<u64>(t.tv_nsec);
}

void sleep_until(u64 ns) {
  const timespec t{static_cast<time_t>(ns / kSecond), static_cast<long>(ns % kSecond)};
  while (::clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &t, nullptr) == EINTR) {
  }
}

// Work: until this thread has used `ns` of processor time since the object was made.
class Work {
public:
  void until(u64 ns) const {
    while (now_ns(CLOCK_THREAD_CPUTIME_ID) - from_ < ns) {
    }
  }

private:
  u64 from_ = now_ns(CLOCK_THREAD_CPUTIME_ID);
};

std::string read_line(int fd) {
  std::string line;
  for (char c; ::read(fd, &c, 1) == 1 && c != '\n';)
    line += c;
  return line;
}

void write_all(int fd, const std::string &s) {
  for (std::size_t n = 0; n < s.size();) {
    const ssize_t w = ::write(fd, s.data() + n, s.size() - n);
    if (w <= 0)
      fail("cannot write to a process");
    n += static_cast<std::size_t>(w);
  }
}

// ---- a process of the car and its topics

struct Times {
  u64 start = 0, from = 0, to = 0, end = 0; // the measured time is from..to
};

class Node;

struct OutBase {
  virtual ~OutBase()       = default;
  virtual bool connected() = 0;
};

struct InBase {
  virtual ~InBase()                              = default;
  virtual void     connect()                     = 0;
  virtual unsigned add_to(zd::WaitSet<> &set) = 0;

  bool     wakes  = false;
  unsigned number = 0; // in the WaitSet
};

class Node {
public:
  Node(const std::string &topics, const std::string &role) : prefix(topics), who(role) {}

  // Connects everything, then waits until the whole car is ready.
  void ready() {
    std::vector<std::thread> connecting; // each waits until the publisher of its topic answers
    for (InBase *i : ins)
      connecting.emplace_back([i] { i->connect(); });
    std::thread all([&] {
      for (auto &c : connecting)
        c.join();
      connected_ = true;
    });
    while (![&] {
      bool ok = true;
      for (OutBase *o : outs)
        ok &= o->connected();
      return ok;
    }() || !connected_)
      ::usleep(200);
    all.join();
    for (InBase *i : ins)
      if (i->wakes && (i->number = i->add_to(set_)) == set_.kNotAdded)
        fail("the WaitSet is full");

    write_all(1, "ready\n");
    const std::string line = read_line(0);
    unsigned long long t[4];
    if (std::sscanf(line.c_str(), "%llu %llu %llu %llu", &t[0], &t[1], &t[2], &t[3]) != 4)
      std::_Exit(1); // the car did not start
    times = {t[0], t[1], t[2], t[3]};
  }

  bool sleep_to(u64 ns) { // false: the drive is over
    if (ns >= times.end)
      return false;
    sleep_until(ns);
    return true;
  }

  bool wait() { // false: the drive is over
    woken_ = set_.wait_for(std::chrono::milliseconds(20));
    return woken_ || now_ns() < times.end;
  }
  bool woken(const InBase &in) const { return woken_.is_ready(in.number); }

  void log(const std::string &what, u64 sent_ns, u64 ns) {
    if (sent_ns < times.from || sent_ns >= times.to)
      return;
    auto &v = lists_[what];
    if (v.empty())
      v.reserve(20000);
    v.push_back(ns);
  }

  // Waits until everybody has stopped, then writes down what it saw.
  void finish() {
    (void)read_line(0);
    std::string text = "who=" + who + " what=counts lost=" + std::to_string(lost) + " bad=" + std::to_string(bad) +
                       " samples=" + std::to_string(samples) + "\n";
    for (const auto &[what, list] : lists_) {
      text += "who=" + who + " what=" + what + " ns=";
      for (const u64 ns : list)
        text += std::to_string(ns) + ",";
      text += "\n";
    }
    write_all(1, text);
  }

  const std::string      prefix, who;
  const u64              born = now_ns();
  Times                  times;
  std::vector<OutBase *> outs;
  std::vector<InBase *>  ins;
  u64                    lost = 0, bad = 0, samples = 0;

private:
  std::atomic<bool>                       connected_{false};
  zd::WaitSet<>                           set_;
  zd::WaitSet<>::Woken                    woken_;
  std::map<std::string, std::vector<u64>> lists_;
};

template <class T> class Out final : public OutBase {
public:
  explicit Out(Node &node)
      : server_(node.prefix + Of<T>::kName, options()), pub_(server_.wiring(), server_.publisher_options()) {
    if (!server_.ok())
      fail(server_.error());
    node.outs.push_back(this);
  }

  bool connected() override {
    pub_.collect();
    return pub_.serving() == (zc::Mask{1} << Of<T>::kSubscribers) - 1;
  }

  // fill(sample, number) writes all but head and tail.
  template <class F> void send(u64 origin_ns, u64 handover_ns, F &&fill) {
    auto loan = pub_.loan();
    if (!loan)
      fail("no loan");
    T *t = new (loan.data()) T;
    ++seq_;
    fill(*t, seq_);
    t->tail         = seq_;
    t->head         = {seq_, 0, origin_ns, handover_ns};
    t->head.sent_ns = now_ns();
    (void)pub_.publish(std::move(loan), sizeof(T));
  }

private:
  static typename zd::posix::TopicServer<Cfg<T>>::Options options() {
    typename zd::posix::TopicServer<Cfg<T>>::Options o;
    o.poll_every = Of<T>::kPollEvery;
    return o;
  }

  zd::posix::TopicServer<Cfg<T>> server_;
  zd::Publisher<Cfg<T>>          pub_;
  u64                            seq_ = 0;
};

enum class Get { kAll, kAllAndWake, kLatest };

template <class T> class In final : public InBase {
public:
  In(Node &node, Get get) : node_(node), get_(get), hop_(std::string("hop_") + Of<T>::kName) {
    wakes = get == Get::kAllAndWake;
    node.ins.push_back(this);
  }

  void connect() override {
    typename zd::posix::TopicClient<Cfg<T>>::Options o;
    o.subscriber.wakeups  = wakes;
    o.subscriber.delivery = get_ == Get::kLatest ? zd::Delivery::kLatest : zd::Delivery::kQueue;
    client_.emplace(node_.prefix + Of<T>::kName, o);
    if (!client_->ok())
      fail(node_.who + " cannot connect to " + Of<T>::kName);
  }

  unsigned add_to(zd::WaitSet<> &set) override { return set.add(client_->subscriber()); }

  // f(sample, hand-over time since the sensor), in place, for everything that waits.
  template <class F> void each(F &&f) {
    while (auto s = client_->subscriber().take()) {
      const u64 at = now_ns();
      if (s->size() != sizeof(T))
        fail("a sample has the wrong size");
      const T   &t        = *std::launder(reinterpret_cast<const T *>(s->data()));
      const u64  hop      = at - t.head.sent_ns;
      const bool measured = t.head.sent_ns >= node_.times.from && t.head.sent_ns < node_.times.to;
      if (measured) {
        ++node_.samples;
        node_.bad += t.tail != t.head.seq;
        if (get_ != Get::kLatest) {
          node_.log(hop_, t.head.sent_ns, hop);
          node_.lost += last_ == 0 ? 0 : t.head.seq - last_ - 1;
        }
      }
      if (last_ == 0)
        first_ns = at;
      last_ = t.head.seq;
      f(t, t.head.handover_ns + hop);
    }
  }

  u64 first_ns = 0; // when the first sample came

private:
  Node                                         &node_;
  Get                                           get_;
  std::string                                   hop_;
  std::optional<zd::posix::TopicClient<Cfg<T>>> client_;
  u64                                           last_ = 0;
};

// ---- what the processes do

std::uint32_t spot_x(u64 image) { return static_cast<std::uint32_t>(image * 37 % (kWidth - kSpot)); }
std::uint32_t spot_y(u64 image) { return static_cast<std::uint32_t>(image * 23 % (kHeight - kSpot)); }

void camera(Node &n) {
  Out<Image> image(n);
  std::vector<std::uint8_t> scene(sizeof(Image::pixels)); // in the camera's own memory
  for (std::size_t i = 0; i < scene.size(); ++i)
    scene[i] = static_cast<std::uint8_t>(i * 31 % 127);
  n.ready();
  for (u64 k = 0; n.sleep_to(n.times.start + k * kSecond / 30); ++k)
    image.send(now_ns(), 0, [&](Image &i, u64 seq) {
      i.width  = kWidth;
      i.height = kHeight;
      i.stride = kWidth * 3;
      std::memcpy(i.pixels, scene.data(), scene.size());
      for (std::uint32_t y = 0; y < kSpot; ++y)
        std::memset(i.pixels + (spot_y(seq) + y) * i.stride + spot_x(seq) * 3, 255, kSpot * 3);
    });
}

void lidar(Node &n) {
  Out<Points>        points(n);
  std::vector<Point> scene(kMostPoints);
  for (u64 i = 0; i < kMostPoints; ++i)
    scene[i] = {static_cast<float>(i % 400), static_cast<float>(i % 300), static_cast<float>(i % 5) * 0.1f, 1.0f};
  n.ready();
  for (u64 k = 0; n.sleep_to(n.times.start + 7 * kMs + k * kSecond / 10); ++k)
    points.send(now_ns(), 0, [&](Points &p, u64 seq) {
      p.count = kFewestPoints + seq * 7919 % (kMostPoints - kFewestPoints + 1);
      std::memcpy(p.point, scene.data(), p.count * sizeof(Point));
    });
}

void vehicle(Node &n) {
  Out<Imu>    imu(n);
  Out<Wheels> wheels(n);
  Out<Radar>  radar(n);
  Out<Gnss>   gnss(n);
  n.ready();
  const u64 periods[4] = {kMs, 2 * kMs, 50 * kMs, 100 * kMs};
  u64       at[4];
  for (u64 i = 0; i < 4; ++i)
    at[i] = n.times.start + i * 170 * kUs; // not all at once
  for (;;) {
    const unsigned i = static_cast<unsigned>(std::min_element(at, at + 4) - at);
    if (!n.sleep_to(at[i]))
      return;
    at[i] += periods[i];
    const u64 t = now_ns();
    switch (i) {
    case 0:
      imu.send(t, 0, [](Imu &s, u64 k) {
        for (int j = 0; j < 3; ++j)
          s.accel[j] = s.gyro[j] = static_cast<double>(k) * 0.001;
      });
      n.log("send_imu", t, now_ns() - t);
      break;
    case 1:
      wheels.send(t, 0, [](Wheels &s, u64 k) {
        for (double &v : s.speed)
          v = static_cast<double>(k % 30);
      });
      break;
    case 2:
      radar.send(t, 0, [](Radar &s, u64 k) {
        s.count = 64;
        for (RadarTarget &r : s.target)
          r = {static_cast<double>(k), 0.1, 2.0, 1.0};
      });
      break;
    default:
      gnss.send(t, 0, [](Gnss &s, u64 k) {
        for (double &p : s.position)
          p = static_cast<double>(k);
        for (double &c : s.covariance)
          c = 0.01;
      });
    }
  }
}

void detector(Node &n) {
  Out<Objects> objects(n);
  In<Image>    images(n, Get::kAllAndWake);
  n.ready();
  while (n.wait())
    images.each([&](const Image &i, u64 handover) {
      const Work work;
      u64        sum = 0, x = 0, y = 0, found = 0;
      for (std::size_t p = 0; p < sizeof i.pixels; p += 64) // looks at all of it
        sum += i.pixels[p];
      for (std::uint32_t row = 0; row < i.height; row += 4)
        for (std::uint32_t col = 0; col < i.width; col += 4)
          if (i.pixels[row * i.stride + col * 3 + 1] == 255) {
            x += col;
            y += row;
            ++found;
          }
      const auto near = [&](u64 total, std::uint32_t corner) {
        return found != 0 && total / found >= corner && total / found < corner + kSpot;
      };
      if (sum == 0 || !near(x, spot_x(i.head.seq)) || !near(y, spot_y(i.head.seq)))
        ++n.bad;
      work.until(5 * kMs);
      objects.send(i.head.origin_ns, handover, [&](Objects &o, u64) {
        o.image = i.head.seq;
        o.count = 128;
        for (Object &b : o.object)
          b = {{static_cast<double>(x), static_cast<double>(y), 0}, {4, 2, 1.5}, 10, 0};
      });
    });
}

void ground_filter(Node &n) {
  Out<Obstacles> obstacles(n);
  In<Points>     points(n, Get::kAllAndWake);
  n.ready();
  while (n.wait())
    points.each([&](const Points &p, u64 handover) {
      const Work work;
      obstacles.send(p.head.origin_ns, handover, [&](Obstacles &o, u64) { // from shared memory to shared memory
        o.count = 0;
        for (u64 i = 0; i < p.count; ++i)
          if (p.point[i].z > 0.25f)
            o.point[o.count++] = p.point[i];
        work.until(2 * kMs);
      });
    });
}

void localization(Node &n) {
  Out<Pose>  pose(n);
  In<Imu>    imu(n, Get::kAllAndWake);
  In<Wheels> wheels(n, Get::kAllAndWake);
  In<Gnss>   gnss(n, Get::kAllAndWake);
  double     speed = 0, x = 0;
  n.ready();
  while (n.wait()) {
    if (n.woken(gnss))
      gnss.each([&](const Gnss &g, u64) { x = 0.9 * x + 0.1 * g.position[0]; });
    if (n.woken(wheels))
      wheels.each([&](const Wheels &w, u64) { speed = w.speed[0]; });
    if (n.woken(imu))
      imu.each([&](const Imu &i, u64 handover) {
        const Work work;
        x += speed * 0.001 + i.accel[0] * 1e-6;
        work.until(20 * kUs);
        pose.send(i.head.origin_ns, handover, [&](Pose &p, u64) {
          for (double &v : p.position)
            v = x;
          for (double &v : p.orientation)
            v = 0.5;
          for (double &v : p.velocity)
            v = speed;
          for (double &v : p.covariance)
            v = 0.01;
        });
      });
  }
}

void planner(Node &n) {
  Out<Trajectory> trajectory(n);
  In<Objects>     objects(n, Get::kAllAndWake);
  In<Obstacles>   obstacles(n, Get::kAllAndWake);
  In<Pose>        pose(n, Get::kLatest);
  In<Radar>       radar(n, Get::kLatest);
  u64             image = 0, origin = 0, spent = 0;
  double          x = 0;
  n.ready();
  const auto plan = [&](const Work &work) {
    pose.each([&](const Pose &p, u64) { x = p.position[0]; });
    radar.each([&](const Radar &r, u64) { x += r.target[0].speed * 1e-6; });
    work.until(kMs);
    trajectory.send(origin, spent, [&](Trajectory &t, u64) {
      t.image = image;
      t.count = 100;
      for (unsigned i = 0; i < 100; ++i)
        t.point[i] = {x + i, 0, 0, 10, i * 0.1};
    });
  };
  while (n.wait()) {
    if (n.woken(objects))
      objects.each([&](const Objects &o, u64 handover) {
        const Work work;
        image  = o.image;
        origin = o.head.origin_ns;
        spent  = handover;
        plan(work);
      });
    if (n.woken(obstacles))
      obstacles.each([&](const Obstacles &o, u64) {
        const Work work;
        const u64  points = kFewestPoints + o.head.seq * 7919 % (kMostPoints - kFewestPoints + 1);
        n.bad += o.count != points / 5 * 2 + (points % 5 == 4 ? 1 : 0); // two of five lie above the ground
        plan(work);
      });
  }
}

void controller(Node &n) {
  Out<Command>   command(n);
  In<Pose>       pose(n, Get::kLatest);
  In<Trajectory> trajectory(n, Get::kLatest);
  Command        next{};
  u64            origin = 0, spent = 0;
  n.ready();
  for (u64 k = 0;; ++k) {
    const u64 tick = n.times.start + 250 * kUs + k * kMs; // a quarter of a millisecond after the imu
    if (!n.sleep_to(tick))
      return;
    const Work work;
    trajectory.each([&](const Trajectory &t, u64) { // until here; the wait for the tick does not count
      next.image              = t.image;
      next.camera_origin_ns   = t.head.origin_ns;
      next.camera_handover_ns = t.head.handover_ns;
      next.steering           = t.point[0].heading;
    });
    pose.each([&](const Pose &p, u64) {
      origin        = p.head.origin_ns;
      spent         = p.head.handover_ns;
      next.throttle = p.velocity[0];
    });
    if (origin == 0)
      continue; // no pose yet
    next.tick_ns = tick;
    work.until(20 * kUs);
    command.send(origin, spent, [&](Command &c, u64) { c = next; });
  }
}

void actuator(Node &n) {
  In<Command> commands(n, Get::kAllAndWake);
  u64         image = 0;
  n.ready();
  while (n.wait())
    commands.each([&](const Command &c, u64 handover) {
      const u64 sent = c.head.sent_ns, hop = handover - c.head.handover_ns, at = sent + hop;
      n.log("imu_to_motor", sent, at - c.head.origin_ns);
      n.log("imu_handover", sent, handover);
      n.log("after_tick", sent, at - c.tick_ns);
      if (c.image != image) {
        image = c.image;
        n.log("camera_to_motor", sent, at - c.camera_origin_ns);
        n.log("camera_handover", sent, c.camera_handover_ns + hop);
      }
    });
}

void recorder(Node &n, bool hangs) {
  std::vector<std::uint8_t> file(64u << 20, 1); // the last 64 MB
  std::size_t               end = 0;
  const auto                put = [&](const auto &sample, u64) {
    if (end + sizeof sample > file.size())
      end = 0;
    std::memcpy(file.data() + end, &sample, sizeof sample);
    end += sizeof sample;
  };
  In<Image>      image(n, Get::kAllAndWake);
  In<Points>     points(n, Get::kAllAndWake);
  In<Imu>        imu(n, Get::kAllAndWake);
  In<Wheels>     wheels(n, Get::kAllAndWake);
  In<Radar>      radar(n, Get::kAllAndWake);
  In<Gnss>       gnss(n, Get::kAllAndWake);
  In<Objects>    objects(n, Get::kAllAndWake);
  In<Obstacles>  obstacles(n, Get::kAllAndWake);
  In<Pose>       pose(n, Get::kAllAndWake);
  In<Trajectory> trajectory(n, Get::kAllAndWake);
  In<Command>    command(n, Get::kAllAndWake);
  n.ready();
  u64        next_hang = n.times.from + 200 * kMs;
  const auto save      = [&](auto &in) {
    if (n.woken(in))
      in.each(put);
  };
  while (n.wait()) {
    save(imu), save(wheels), save(pose), save(command), save(radar), save(gnss), save(objects), save(trajectory);
    save(points), save(obstacles), save(image);
    if (hangs && now_ns() >= next_hang) {
      sleep_until(next_hang + 300 * kMs);
      next_hang += kSecond;
    }
  }
  const u64 complete = std::max({image.first_ns, points.first_ns, imu.first_ns, wheels.first_ns, radar.first_ns, gnss.first_ns,
                                 objects.first_ns, obstacles.first_ns, pose.first_ns, trajectory.first_ns, command.first_ns});
  if (n.born > n.times.from && imu.first_ns != 0)
    n.log("complete", n.times.from, complete - n.born);
}

void viewer(Node &n) {
  In<Image>   images(n, Get::kLatest);
  In<Objects> objects(n, Get::kLatest);
  n.ready();
  for (u64 k = 0; n.sleep_to(n.times.start + 20 * kMs + k * kSecond / 10); ++k) {
    images.each([&](const Image &i, u64) {
      const std::uint8_t *spot = i.pixels + (spot_y(i.head.seq) + 5) * i.stride + (spot_x(i.head.seq) + 5) * 3;
      u64                 sum  = 0;
      for (std::size_t p = 0; p < sizeof i.pixels; p += 512)
        sum += i.pixels[p];
      n.bad += *spot != 255 || sum == 0;
    });
    objects.each([](const Objects &, u64) {});
  }
}

// ---- starting the processes

const char *const kRoles[] = {"camera",  "lidar",      "vehicle",  "detector", "ground_filter", "localization",
                              "planner", "controller", "actuator", "recorder", "viewer"};

struct Child {
  std::string role;
  pid_t       pid = 0;
  int         to = -1, from = -1; // its stdin and stdout
};

void run(const std::string &role, const std::string &prefix, bool hangs) {
  Node n(prefix, role);
  // clang-format off
  if (role == "camera") camera(n);
  else if (role == "lidar") lidar(n);
  else if (role == "vehicle") vehicle(n);
  else if (role == "detector") detector(n);
  else if (role == "ground_filter") ground_filter(n);
  else if (role == "localization") localization(n);
  else if (role == "planner") planner(n);
  else if (role == "controller") controller(n);
  else if (role == "actuator") actuator(n);
  else if (role == "recorder") recorder(n, hangs);
  else viewer(n);
  // clang-format on
  n.finish();
}

Child spawn(const std::string &role, const std::string &prefix, bool hangs, bool polite = false) {
  int to[2], from[2];
  if (::pipe2(to, O_CLOEXEC) != 0 || ::pipe2(from, O_CLOEXEC) != 0)
    fail("no pipes");
  const pid_t parent = ::getpid(), pid = ::fork();
  if (pid < 0)
    fail("cannot fork");
  if (pid == 0) {
    ::prctl(PR_SET_PDEATHSIG, SIGKILL); // nothing stays behind
    if (::getppid() != parent)
      std::_Exit(1);
    if (role == "endless loop") {
      if (polite && ::nice(19) != 19)
        fail("cannot lower the priority");
      for (volatile unsigned i = 0;;)
        i = i + 1;
    }
    ::dup2(to[0], 0);
    ::dup2(from[1], 1);
    for (int fd : {to[0], to[1], from[0], from[1]})
      ::close(fd);
    run(role, prefix, hangs);
    std::_Exit(0);
  }
  ::close(to[0]);
  ::close(from[1]);
  return {role, pid, to[1], from[0]};
}

u64 cpu_ns(pid_t pid) {
  clockid_t clock;
  return ::clock_getcpuclockid(pid, &clock) == 0 ? now_ns(clock) : 0;
}

// Its share of the shared memory it uses: memory of two processes counts half for each.
u64 shared_kb(pid_t pid) {
  u64 kb = 0;
  if (std::FILE *f = std::fopen(("/proc/" + std::to_string(pid) + "/smaps_rollup").c_str(), "r")) {
    unsigned long long v = 0;
    for (char line[256]; std::fgets(line, sizeof line, f) != nullptr;)
      if (std::sscanf(line, "Pss_Shmem: %llu", &v) == 1)
        kb = v;
    std::fclose(f);
  }
  return kb;
}

} // namespace

int main(int argc, char **argv) {
  const std::string how     = argc > 1 ? argv[1] : "";
  const double      seconds = argc > 2 ? std::atof(argv[2]) : 3;
  if ((how != "normal" && how != "busy" && how != "nice" && how != "hang" && how != "crash") || seconds < 2)
    fail("usage: bench_car normal|busy|nice|hang|crash [SECONDS, at least 2]");

  const std::string  prefix = "/car/p" + std::to_string(::getpid()) + "/";
  const std::string  label  = "impl=" ZC_NAME " case=" + how + " ";
  const u64          begin  = now_ns();
  std::vector<Child> car;
  for (const char *role : kRoles)
    car.push_back(spawn(role, prefix, how == "hang"));
  for (const Child &c : car)
    if (read_line(c.from) != "ready")
      fail(c.role + " is not ready");
  std::string text = label + "who=car what=setup ns=" + std::to_string(now_ns() - begin) + ",\n";

  std::vector<Child> others;
  if (how == "busy" || how == "nice")
    for (long i = ::sysconf(_SC_NPROCESSORS_ONLN); i > 0; --i)
      others.push_back(spawn("endless loop", prefix, false, how == "nice"));

  Times t;
  t.start                = now_ns() + 50 * kMs;
  t.from                 = t.start + 300 * kMs;
  t.to                   = t.from + static_cast<u64>(seconds * 1e9);
  t.end                  = t.to + 100 * kMs;
  const std::string when = std::to_string(t.start) + " " + std::to_string(t.from) + " " + std::to_string(t.to) + " " + std::to_string(t.end) + "\n";
  for (const Child &c : car)
    write_all(c.to, when);

  sleep_until(t.from);
  std::vector<u64> cpu;
  for (const Child &c : car)
    cpu.push_back(cpu_ns(c.pid));
  if (how == "crash") {
    sleep_until(t.from + kSecond);
    for (Child &c : car)
      if (c.role == "recorder") {
        ::kill(c.pid, SIGKILL);
        ::waitpid(c.pid, nullptr, 0);
        ::close(c.to);
        ::close(c.from);
        c = spawn("recorder", prefix, false);
        write_all(c.to, when);
      }
  }
  sleep_until(t.to);
  for (std::size_t i = 0; i < car.size(); ++i) {
    const u64 used = cpu_ns(car[i].pid) - cpu[i];
    if (how != "crash")
      text += label + "who=" + car[i].role + " what=cpu percent=" + std::to_string(100 * static_cast<double>(used) / (seconds * 1e9)) + "\n";
  }
  u64 kb = 0;
  for (const Child &c : car)
    kb += shared_kb(c.pid);
  text += label + "who=car what=shared_memory kb=" + std::to_string(kb) + "\n";
  for (const Child &c : others) {
    ::kill(c.pid, SIGKILL);
    ::waitpid(c.pid, nullptr, 0);
  }

  sleep_until(t.end + 50 * kMs);
  for (const Child &c : car)
    write_all(c.to, "stop\n");
  for (const Child &c : car) {
    for (std::string line = read_line(c.from); !line.empty(); line = read_line(c.from))
      if (line != "ready")
        text += label + line + "\n";
    int status = 0;
    if (::waitpid(c.pid, &status, 0) != c.pid || status != 0)
      fail(c.role + " failed");
  }
  write_all(1, text);
  return 0;
}
