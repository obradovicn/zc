// Two processes that exchange 22 types, each on a topic of its own: 20 small ones, 32 bytes to 40 kB, and
// two images. "sensors" sends 12 small types and both images to "planner", which sends 8 types back.
//
//   bench_two_processes HOW [--cpus 0,1,3,4] [--seconds 2]
//
// analysis/iceoryx2/iceoryx2_two_processes.rs is the same for iceoryx2: same types, rates, queue lengths and
// threads. bench/run_two_processes.py runs both and prints the tables.
//
//   poll, set   Every type at its rate, 3800 samples a second together. Each process has a thread that
//               sleeps until the next sample is due and sends it, and one that reads everything: it asks all
//               topics in a loop (poll), or sleeps in a WaitSet (set; needs include_v2/). cpus: writer and
//               reader of sensors, writer and reader of planner. The delay goes from just before publish()
//               to just after take(), one reading of the clock included.
//   exchange    No rates: sensors sends one of each of its types, planner takes them all and answers with
//               one of each of its own. One thread per process, on the first two cpus. Of the images only
//               the head is written, so this is what the library costs.
//   frames      As exchange, with all pixels written and read.
//
// Writers fill every byte of a sample. Pixels are copied from a frame of the writer, as from a camera's
// memory. Readers read all of a small sample and one word per cache line of an image, and check them.
#include <pthread.h>
#include <sched.h>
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
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "zc/direct/direct.hpp"
#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"
#if __has_include("zc/direct/communication/wait_set.hpp")
#include "zc/direct/communication/wait_set.hpp"
#define HAS_WAIT_SET 1
#else
#define HAS_WAIT_SET 0
#endif

namespace {

namespace zd = zc::direct;

// ---- the types

struct Head {
  std::uint64_t stamp_ns, seq;
};

// sensors -> planner
struct Imu { Head head; double accel[3], gyro[3]; };
struct WheelSpeeds { Head head; double speed[4]; };
struct SteeringAngle { Head head; double angle, rate; };
struct BrakePressure { Head head; double bar[4]; };
struct MotorState { Head head; double current[2], rpm[2], torque[2], temperature[4]; };
struct GnssFix { Head head; double position[3], velocity[3], covariance[9]; };
struct Odometry { Head head; double pose[7], twist[6], covariance[36]; };
struct RadarTarget { double range, azimuth, speed, cross_section; };
struct RadarTargets { Head head; std::uint64_t count; RadarTarget target[64]; };
struct Ultrasonic { Head head; double distance[12]; };
struct BatteryState { Head head; double cell_voltage[32], current, voltage, charge, temperature; };
struct Temperatures { Head head; double sensor[8]; };
struct DriverInput { Head head; double throttle, brake, wheel, wheel_speed; std::uint64_t buttons, gear; };
struct CameraImage { Head head; std::uint32_t width, height; std::uint64_t stride, reserved[4]; std::uint8_t pixels[1920 * 1080 * 3]; };
struct DepthImage { Head head; std::uint32_t width, height; std::uint64_t stride, reserved[4]; std::uint8_t pixels[1280 * 720 * 2]; };
// planner -> sensors
struct Object { double position[3], size[3], speed, heading; };
struct ObjectList { Head head; std::uint64_t count; Object object[128]; };
struct LaneModel { Head head; double lane[4][16]; };
struct TrajectoryPoint { double x, y, heading, speed, time; };
struct Trajectory { Head head; std::uint64_t count; TrajectoryPoint point[100]; };
struct SteeringCommand { Head head; double angle, rate; };
struct BrakeCommand { Head head; double force, ramp; };
struct ThrottleCommand { Head head; double torque, ramp; };
struct OccupancyGrid { Head head; double origin[2], resolution; std::uint8_t cell[200][200]; };
struct ModuleStatus { std::uint64_t id, state; };
struct SystemStatus { Head head; ModuleStatus module[32]; };

template <class T> constexpr int  kKind  = std::is_same_v<T, CameraImage> ? 1 : std::is_same_v<T, DepthImage> ? 2 : 0;
template <class T> constexpr bool kImage = kKind<T> != 0;
constexpr const char             *kKinds[] = {"small", "camera", "depth"};

// ---- helpers

[[noreturn]] void fail(const char *what) {
  std::fprintf(stderr, "bench_two_processes: %s\n", what);
  std::_Exit(1);
}

std::uint64_t now_ns(clockid_t clock = CLOCK_MONOTONIC) {
  timespec t{};
  ::clock_gettime(clock, &t);
  return static_cast<std::uint64_t>(t.tv_sec) * 1000000000u + static_cast<std::uint64_t>(t.tv_nsec);
}

void sleep_until(std::uint64_t ns) {
  const timespec t{static_cast<time_t>(ns / 1000000000u), static_cast<long>(ns % 1000000000u)};
  while (::clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &t, nullptr) == EINTR) {
  }
}

void pin(int cpu) {
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  if (::pthread_setaffinity_np(::pthread_self(), sizeof set, &set) != 0)
    fail("bad --cpus");
}

std::uint64_t word_at(const std::uint8_t *p) {
  std::uint64_t w;
  std::memcpy(&w, p, sizeof w);
  return w;
}

std::uint64_t one_word_per_line(const std::uint8_t *p, std::size_t bytes) {
  std::uint64_t sum = 0;
  for (std::size_t i = 64; i < bytes; i += 64)
    sum += word_at(p + i);
  return sum;
}

// ---- writing and checking a sample

template <class T> class Content {
public:
  explicit Content(bool pixels) : pixels_(pixels) {
    if constexpr (kImage<T>) {
      frame_.resize(sizeof(T::pixels));
      for (std::size_t i = 0; i < frame_.size(); ++i)
        frame_[i] = static_cast<std::uint8_t>(i * 31);
      sum_ = one_word_per_line(frame_.data(), frame_.size());
    }
  }

  // All but the stamp.
  void write(T &out, std::uint64_t seq) const {
    out.head.seq = seq;
    if constexpr (kImage<T>) {
      out.width  = 1920;
      out.height = 1080;
      out.stride = 5760;
      if (pixels_)
        std::memcpy(out.pixels, frame_.data(), sizeof out.pixels);
      std::memcpy(out.pixels, &seq, sizeof seq);
    } else {
      auto *p = reinterpret_cast<std::uint8_t *>(&out);
      for (std::size_t i = sizeof(Head) / 8; i < sizeof(T) / 8; ++i) {
        const std::uint64_t w = seq + i;
        std::memcpy(p + i * 8, &w, sizeof w);
      }
    }
  }

  bool good(const T &in, std::uint64_t seq) const {
    if constexpr (kImage<T>) {
      return word_at(in.pixels) == seq && (!pixels_ || one_word_per_line(in.pixels, sizeof in.pixels) == sum_);
    } else {
      static_assert(sizeof(T) % 8 == 0);
      constexpr std::size_t from = sizeof(Head) / 8, to = sizeof(T) / 8;
      const auto           *p    = reinterpret_cast<const std::uint8_t *>(&in);
      std::uint64_t         sum  = 0;
      for (std::size_t i = from; i < to; ++i)
        sum += word_at(p + i * 8);
      return sum == seq * (to - from) + (to * (to - 1) - from * (from - 1)) / 2;
    }
  }

private:
  bool                      pixels_;
  std::vector<std::uint8_t> frame_;
  std::uint64_t             sum_ = 0;
};

// ---- the topics

template <class T> struct Cfg {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = kImage<T> ? 3 : 16;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = kImage<T> ? 4 : 16;
  static constexpr std::size_t   kBufferSize  = (sizeof(T) + 63) / 64 * 64;
};

class Out {
public:
  virtual ~Out()                              = default;
  virtual bool connected()                    = 0;
  virtual void send(std::uint64_t seq, bool stamp) = 0;

  std::uint64_t period_ns = 0;
};

template <class T> class TopicOut final : public Out {
public:
  TopicOut(const std::string &topic, bool pixels)
      : server_(topic), content_(pixels), pub_(server_.wiring(), server_.publisher_options()) {
    if (!server_.ok())
      fail(server_.error().c_str());
  }

  bool connected() override {
    pub_.collect();
    return pub_.serving() != 0;
  }

  void send(std::uint64_t seq, bool stamp) override {
    auto loan = pub_.loan();
    if (!loan)
      fail("no loan");
    T *sample = new (loan.data()) T;
    content_.write(*sample, seq);
    sample->head.stamp_ns = stamp ? now_ns() : 0;
    (void)pub_.publish(std::move(loan), sizeof(T));
  }

private:
  zd::posix::TopicServer<Cfg<T>> server_;
  Content<T>                     content_;
  zd::Publisher<Cfg<T>>          pub_;
};

// What a reader has seen between two points in time.
struct Log {
  std::uint64_t              from = 0, to = 0;
  std::vector<std::uint64_t> delays[3]; // ns, one list for each of kKinds
  std::uint64_t              lost = 0, bad = 0;
};

class In {
public:
  virtual ~In()                    = default;
  virtual unsigned take(Log *log) = 0; // everything that waits
#if HAS_WAIT_SET
  virtual unsigned add_to(zd::WaitSet<> &set) = 0;
#endif
};

template <class T> class TopicIn final : public In {
public:
  TopicIn(const std::string &topic, bool wakeups, bool pixels)
      : client_(topic, options(wakeups)), content_(pixels) {
    if (!client_.ok())
      fail("cannot connect");
  }

  unsigned take(Log *log) override {
    unsigned n = 0;
    while (auto s = client_.subscriber().take()) {
      const std::uint64_t at = log != nullptr ? now_ns() : 0;
      if (s->size() != sizeof(T))
        fail("a sample has the wrong size");
      const T             &sample = *std::launder(reinterpret_cast<const T *>(s->data()));
      const std::uint64_t  seq    = sample.head.seq;
      const bool           good   = content_.good(sample, seq);
      ++n;
      if (log == nullptr) {
        if (!good || seq != last_ + 1)
          fail("a sample was lost or damaged");
      } else if (sample.head.stamp_ns >= log->from && sample.head.stamp_ns < log->to) {
        log->delays[kKind<T>].push_back(at - sample.head.stamp_ns);
        log->bad += !good;
        log->lost += seq - last_ - 1;
      }
      last_ = seq;
    }
    return n;
  }

#if HAS_WAIT_SET
  unsigned add_to(zd::WaitSet<> &set) override { return set.add(client_.subscriber()); }
#endif

private:
  static typename zd::posix::TopicClient<Cfg<T>>::Options options(bool wakeups) {
    typename zd::posix::TopicClient<Cfg<T>>::Options o;
    o.subscriber.wakeups = wakeups;
    return o;
  }

  zd::posix::TopicClient<Cfg<T>> client_;
  Content<T>                     content_;
  std::uint64_t                  last_ = 0;
};

struct Topics {
  std::string                       prefix;
  bool                              wakeups, pixels;
  std::vector<std::unique_ptr<Out>> out;
  std::vector<std::unique_ptr<In>>  in;

  template <class T> void add(bool sending, const char *name, std::uint64_t period_us) {
    if (sending) {
      out.emplace_back(new TopicOut<T>(prefix + name, pixels));
      out.back()->period_ns = period_us * 1000;
    } else {
      in.emplace_back(new TopicIn<T>(prefix + name, wakeups, pixels));
    }
  }

  void from_sensors(bool sending) {
    add<Imu>(sending, "imu", 1000);
    add<WheelSpeeds>(sending, "wheel_speeds", 2000);
    add<SteeringAngle>(sending, "steering_angle", 2000);
    add<BrakePressure>(sending, "brake_pressure", 2000);
    add<MotorState>(sending, "motor_state", 5000);
    add<GnssFix>(sending, "gnss_fix", 100000);
    add<Odometry>(sending, "odometry", 10000);
    add<RadarTargets>(sending, "radar_targets", 50000);
    add<Ultrasonic>(sending, "ultrasonic", 20000);
    add<BatteryState>(sending, "battery_state", 100000);
    add<Temperatures>(sending, "temperatures", 100000);
    add<DriverInput>(sending, "driver_input", 10000);
    add<CameraImage>(sending, "camera_image", 33333);
    add<DepthImage>(sending, "depth_image", 33333);
  }
  void from_planner(bool sending) {
    add<ObjectList>(sending, "object_list", 50000);
    add<LaneModel>(sending, "lane_model", 33333);
    add<Trajectory>(sending, "trajectory", 20000);
    add<SteeringCommand>(sending, "steering_command", 5000);
    add<BrakeCommand>(sending, "brake_command", 5000);
    add<ThrottleCommand>(sending, "throttle_command", 5000);
    add<OccupancyGrid>(sending, "occupancy_grid", 100000);
    add<SystemStatus>(sending, "system_status", 100000);
  }
  void add_out(bool sensors) { sensors ? from_sensors(true) : from_planner(true); }
  void add_in(bool sensors) { sensors ? from_planner(false) : from_sensors(false); }

  bool connected() {
    bool all = true;
    for (auto &o : out)
      all &= o->connected();
    return all;
  }
};

struct Args {
  std::string how;
  int         cpus[4] = {0, 1, 3, 4};
  double      seconds = 2;
};

// ---- poll, set

void run_at_rates(const Args &a, bool sensors, const std::string &prefix, std::uint64_t start) {
  const std::uint64_t from = start + 300000000u, to = from + static_cast<std::uint64_t>(a.seconds * 1e9);
  std::atomic<bool>   stop{false};
  std::atomic<int>    left{2};
  Log                 log;
  log.from = from;
  log.to   = to;
  for (auto &d : log.delays)
    d.reserve(100000);

  std::thread writer([&] {
    pin(a.cpus[sensors ? 0 : 2]);
    Topics t{prefix, false, true, {}, {}};
    t.add_out(sensors);
    while (!t.connected())
      if (now_ns() > start)
        fail("not connected in time");

    struct Due {
      std::uint64_t at, seq;
    };
    std::vector<Due> due;
    for (std::size_t i = 0; i < t.out.size(); ++i) // not all at once
      due.push_back({start + (i * 373000) % t.out[i]->period_ns, 0});
    for (;;) {
      std::uint64_t next = ~std::uint64_t{0};
      for (const Due &d : due)
        next = std::min(next, d.at);
      if (next >= to + 10000000u)
        break;
      sleep_until(next);
      for (std::size_t i = 0; i < due.size(); ++i)
        if (due[i].at <= next) {
          t.out[i]->send(++due[i].seq, true);
          due[i].at += t.out[i]->period_ns;
        }
    }
    --left;
    while (left != 0) // the readers of both processes are done by then
      ::usleep(1000);
    ::usleep(50000);
  });

  std::thread reader([&] {
    pin(a.cpus[sensors ? 1 : 3]);
    Topics t{prefix, a.how == "set", true, {}, {}};
    t.add_in(sensors);
#if HAS_WAIT_SET
    zd::WaitSet<>         set;
    std::vector<unsigned> number;
    if (a.how == "set")
      for (auto &i : t.in) {
        number.push_back(i->add_to(set));
        if (number.back() == set.kNotAdded)
          fail("the set is full");
      }
    while (a.how == "set" && !stop.load(std::memory_order_relaxed)) {
      const auto woken = set.wait_for(std::chrono::milliseconds(20));
      for (std::size_t i = 0; i < t.in.size(); ++i)
        if (woken.is_ready(number[i]))
          t.in[i]->take(&log);
    }
#endif
    while (!stop.load(std::memory_order_relaxed))
      for (auto &i : t.in)
        i->take(&log);
    --left;
  });

  clockid_t writer_clock, reader_clock;
  if (::pthread_getcpuclockid(writer.native_handle(), &writer_clock) != 0 ||
      ::pthread_getcpuclockid(reader.native_handle(), &reader_clock) != 0)
    fail("no thread clocks");
  sleep_until(from);
  const std::uint64_t w0 = now_ns(writer_clock), r0 = now_ns(reader_clock);
  sleep_until(to);
  const std::uint64_t w1 = now_ns(writer_clock), r1 = now_ns(reader_clock);
  sleep_until(to + 60000000u);
  stop = true;
  writer.join();
  reader.join();

  std::printf("bench=rates impl=" ZC_NAME " how=%s process=%s writer_cpu_percent=%.3f reader_cpu_percent=%.3f lost=%llu bad=%llu\n",
              a.how.c_str(), sensors ? "sensors" : "planner", 100 * static_cast<double>(w1 - w0) / (a.seconds * 1e9),
              100 * static_cast<double>(r1 - r0) / (a.seconds * 1e9), static_cast<unsigned long long>(log.lost), static_cast<unsigned long long>(log.bad));
  for (int kind = 0; kind < 3; ++kind) {
    std::printf("bench=delays impl=" ZC_NAME " how=%s size=%s ns=", a.how.c_str(), kKinds[kind]);
    for (const std::uint64_t d : log.delays[kind])
      std::printf("%llu,", static_cast<unsigned long long>(d));
    std::printf("\n");
  }
}

// ---- exchange, frames

void run_exchange(const Args &a, bool sensors, const std::string &prefix) {
  const bool     pixels = a.how == "frames";
  const unsigned warm = pixels ? 20 : 2000, rounds = pixels ? 200 : 40000;
  Topics         t{prefix, false, pixels, {}, {}};
  t.add_out(sensors);
  std::atomic<bool> in_done{false};
  std::thread       connect([&] { // connecting waits for the other process, which waits for us
    t.add_in(sensors);
    in_done = true;
  });
  while (!t.connected() || !in_done) { // connected() lets the other process in
  }
  connect.join();
  pin(a.cpus[sensors ? 0 : 1]);

  std::uint64_t begin = 0;
  for (std::uint64_t r = 1; r <= warm + rounds; ++r) {
    if (r == warm + 1)
      begin = now_ns();
    if (sensors)
      for (auto &o : t.out)
        o->send(r, false);
    for (auto &i : t.in)
      while (i->take(nullptr) == 0) {
      }
    if (!sensors)
      for (auto &o : t.out)
        o->send(r, false);
  }
  const double ns = static_cast<double>(now_ns() - begin) / rounds;
  if (sensors)
    std::printf("bench=exchange impl=" ZC_NAME " how=%s round_us=%.3f sample_ns=%.1f\n", a.how.c_str(), ns / 1000, ns / 22);
  ::usleep(20000); // the other process takes our last samples
}

} // namespace

int main(int argc, char **argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--cpus" && i + 1 < argc && std::sscanf(argv[i + 1], "%d,%d,%d,%d", &a.cpus[0], &a.cpus[1], &a.cpus[2], &a.cpus[3]) == 4)
      ++i;
    else if (arg == "--seconds" && i + 1 < argc)
      a.seconds = std::atof(argv[++i]);
    else
      a.how = arg;
  }
  const bool rates = a.how == "poll" || (HAS_WAIT_SET && a.how == "set");
  if ((!rates && a.how != "exchange" && a.how != "frames") || a.seconds <= 0)
    fail("usage: bench_two_processes poll|set|exchange|frames [--cpus 0,1,3,4] [--seconds 2]");

  std::printf("bench=types bytes=%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu,%zu\n",
              sizeof(Imu), sizeof(WheelSpeeds), sizeof(SteeringAngle), sizeof(BrakePressure), sizeof(MotorState), sizeof(GnssFix),
              sizeof(Odometry), sizeof(RadarTargets), sizeof(Ultrasonic), sizeof(BatteryState), sizeof(Temperatures), sizeof(DriverInput),
              sizeof(CameraImage), sizeof(DepthImage), sizeof(ObjectList), sizeof(LaneModel), sizeof(Trajectory), sizeof(SteeringCommand),
              sizeof(BrakeCommand), sizeof(ThrottleCommand), sizeof(OccupancyGrid), sizeof(SystemStatus));
  std::fflush(stdout);

  const std::string   prefix = "/two/p" + std::to_string(::getpid()) + "/";
  const std::uint64_t start  = now_ns() + 700000000u;
  const pid_t         child  = ::fork();
  if (child < 0)
    fail("cannot fork");
  if (rates)
    run_at_rates(a, child != 0, prefix, start);
  else
    run_exchange(a, child != 0, prefix);
  if (child == 0) {
    std::fflush(stdout);
    std::_Exit(0);
  }
  int status = 0;
  if (::waitpid(child, &status, 0) != child || status != 0)
    fail("the other process failed");
  return 0;
}
