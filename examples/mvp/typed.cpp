// Use case: typed samples described in IDL.
//
// examples/mvp/idl describes WheelSpeed (idl/demo.lua), the app that writes it and the app that reads it
// (apps/*/io.lua), and deployment typed (deploy/typed.lua): one channel in shared memory, both apps developed
// to ASIL B. zidl generates speed_writer/io.hpp and speed_reader/io.hpp: the struct, the channel's Config,
// and an Io per app. The reader reads the writer's struct in place. Each app runs in a process of its own.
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
  speed_reader::Io io(options); // joins slot 0; refused for another layout or type
  if (!io.ok())
    return 1;

  auto speed = io.speed_in.wait_for(2s); // in place: B reads B
  if (!speed)
    return 1;
  const std::string_view topic = speed_reader::SpeedInSetup::Channel::kName;
  std::printf("%.*s: front left %.1f m/s, counter %u\n", static_cast<int>(topic.size()),
              topic.data(), speed->speed.fl, speed->counter);
  return speed->counter == 1 ? 0 : 1;
}

static int write_speed(const zc::idl::Options &options) {
  speed_writer::Io io(options); // creates the topic: its Config comes from the deployment
  for (int i = 0; i < 2000 && io.speeds.publisher().serving() == 0; ++i) {
    io.collect(); // serves the reader's join
    std::this_thread::sleep_for(1ms);
  }

  auto loan     = io.speeds.loan(); // a WheelSpeed in the loaned buffer, not cleared
  loan->stamp   = zc::idl::monotonic_ns();
  loan->speed   = demo::PerWheel{12.5f, 12.4f, 12.6f, 12.5f}; // fl, fr, rl, rr
  loan->health  = demo::WheelSpeed::Health::kOk;
  loan->counter = 1;
  return io.speeds.publish(std::move(loan)) ? 0 : 1; // the size is sizeof(WheelSpeed)
}

int main() {
  zc::idl::Options options;
  options.topic_prefix = "/mvp" + std::to_string(::getpid()); // side by side with other runs
  options.same_user    = true; // both processes run as this user, not as the deployment's uids

  const pid_t reader = ::fork();
  if (reader == 0)
    std::exit(read_speed(options));

  const int written = write_speed(options);
  int       status  = 0;
  ::waitpid(reader, &status, 0);
  return written == 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 1;
}
