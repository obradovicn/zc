// Use case: checks that keep bad samples from the code.
//
// In deployment checks the channel carries a CRC after each wheel speed (crc = true), and the monitor states
// three checks (apps/speed_monitor/io.lua): the age of a sample (max_age 1 s), the model's ranges, and the CRC.
// zidl generates them. The Reader runs them before the application sees a sample; a sample that fails is
// given back unseen and counted by reason. Here the writer sends a good sample, four bad ones, and a good one:
// a speed out of range, an old sample, a sample changed after its CRC was computed, and a sample without its
// CRC. The last two are faults, made through the library's Publisher under the Writer.
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

#include "speed_monitor/io.hpp"
#include "speed_writer/io.hpp"

using namespace std::chrono_literals;

namespace {

using Setup = speed_monitor::CheckedSpeedsSetup;
static_assert(Setup::kCheckCrc && Setup::kMaxAgeNs == 1'000'000'000,
              "the CRC, the age and the ranges");

int monitor(const zc::idl::Options &options) {
  speed_monitor::Io io(options);
  if (!io.ok())
    return 1;

  std::uint32_t used[6] = {};
  unsigned      n       = 0;
  while (n < 6) {
    auto speed = io.checked_speeds.wait_for(2s); // only a sample that passed every check
    if (!speed)
      break;
    used[n++] = speed->counter;
    if (speed->counter == 6)
      break;
  }

  const zc::idl::Rejected &r = io.checked_speeds.rejected();
  std::printf(
      "used samples %u and %u; rejected %llu out of range, %llu old, %llu with a wrong CRC, "
      "%llu malformed\n",
      used[0], used[1], static_cast<unsigned long long>(r.range),
      static_cast<unsigned long long>(r.age), static_cast<unsigned long long>(r.crc),
      static_cast<unsigned long long>(r.malformed));
  return n == 2 && used[0] == 1 && used[1] == 6 && r.range == 1 && r.age == 1 && r.crc == 1 &&
                 r.malformed == 1
             ? 0
             : 1;
}

demo::WheelSpeed good(std::uint32_t counter) {
  demo::WheelSpeed s{};
  s.stamp   = zc::idl::monotonic_ns();
  s.speed   = demo::PerWheel{13.9f, 13.9f, 13.8f, 13.9f};
  s.health  = demo::WheelSpeed::Health::kOk;
  s.counter = counter;
  return s;
}

int write_speeds(const zc::idl::Options &options) {
  speed_writer::Io io(options);
  for (int i = 0; i < 2000 && io.speeds.publisher().serving() == 0; ++i) {
    io.collect(); // serves the monitor's join
    std::this_thread::sleep_for(1ms);
  }

  const auto send = [&](const demo::WheelSpeed &s) {
    auto loan = io.speeds.loan();
    if (loan) {
      *loan = s;
      (void)io.speeds.publish(std::move(loan)); // adds the CRC
    }
  };
  send(good(1));
  demo::WheelSpeed fast = good(2);
  fast.speed.fl         = 150.f; // the model allows -100..100 m/s
  send(fast);
  demo::WheelSpeed old = good(3);
  old.stamp -= 5'000'000'000; // 5 s old
  send(old);

  // Faults: the library's Publisher, under the Writer, publishes bytes the Writer would not.
  auto &raw = io.speeds.publisher();
  if (auto late = raw.loan()) { // a sample changed after its CRC was computed: still in range
    const demo::WheelSpeed s = good(4);
    std::memcpy(late.data(), &s, sizeof s);
    zc::idl::store(reinterpret_cast<std::byte *>(late.data()) + sizeof s,
                   zc::idl::crc32c(&s, sizeof s));
    const float changed = 99.f;
    std::memcpy(late.data() + offsetof(demo::WheelSpeed, speed), &changed, sizeof changed);
    (void)raw.publish(std::move(late), static_cast<std::uint32_t>(sizeof s + 4));
  }
  if (auto short_one = raw.loan()) { // a sample without its CRC: the wrong size
    const demo::WheelSpeed s = good(5);
    std::memcpy(short_one.data(), &s, sizeof s);
    (void)raw.publish(std::move(short_one), static_cast<std::uint32_t>(sizeof s));
  }
  send(good(6));
  return 0;
}

} // namespace

int main() {
  zc::idl::Options options;
  options.topic_prefix = "/mvp" + std::to_string(::getpid());
  options.same_user    = true;

  const pid_t monitor_pid = ::fork();
  if (monitor_pid == 0)
    std::exit(monitor(options));

  const int written = write_speeds(options);
  int       status  = 0;
  ::waitpid(monitor_pid, &status, 0);
  return written == 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 1;
}
