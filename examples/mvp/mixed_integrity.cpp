// Use case: a reader that needs more integrity than its publisher is developed to.
//
// The same two apps as in the use case typed, in deployment mixed_integrity (examples/mvp/idl/deploy): the
// writer is developed to ASIL B, the reader to ASIL D. From that zidl derives the reader's setup: it may not
// read a B publisher in place, so it takes snapshots, private copies that the publisher can no longer change,
// and checks the copy. The reader's code is the code of the use case typed; only the deployment differs.
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

#include "speed_reader/io.hpp"
#include "speed_writer/io.hpp"

using namespace std::chrono_literals;

static int read_speed(const zc::idl::Options &options) {
  speed_reader::Io io(options);
  if (!io.ok())
    return 1;

  static_assert(speed_reader::SpeedInSetup::kTake == zc::idl::Take::kSnapshot,
                "D reads B as snapshots");
  auto speed = io.speed_in.wait_for(2s); // copied, then checked: the same call as in place

  const char *const level[] = {"QM", "A", "B", "C", "D"}; // Integrity, in order
  std::printf("publisher developed to %s, zero copy allowed: %s, speed %.1f m/s\n",
              level[static_cast<int>(io.speed_in.subscriber().publisher_integrity())],
              io.speed_in.subscriber().zero_copy_allowed() ? "yes" : "no",
              speed ? speed->speed.fl : 0.f);
  return speed && speed->speed.fl == 27.8f && !io.speed_in.subscriber().zero_copy_allowed() ? 0 : 1;
}

static int write_speed(const zc::idl::Options &options) {
  speed_writer::Io io(options);
  for (int i = 0; i < 2000 && io.speeds.publisher().serving() == 0; ++i) {
    io.collect();
    std::this_thread::sleep_for(1ms);
  }

  auto loan     = io.speeds.loan();
  loan->stamp   = zc::idl::monotonic_ns();
  loan->speed   = demo::PerWheel{27.8f, 27.8f, 27.7f, 27.9f};
  loan->health  = demo::WheelSpeed::Health::kOk;
  loan->counter = 1;
  return io.speeds.publish(std::move(loan)) ? 0 : 1;
}

int main() {
  zc::idl::Options options;
  options.topic_prefix = "/mvp" + std::to_string(::getpid());
  options.same_user    = true;

  const pid_t reader = ::fork();
  if (reader == 0)
    std::exit(read_speed(options));

  const int written = write_speed(options);
  int       status  = 0;
  ::waitpid(reader, &status, 0);
  return written == 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 1;
}
