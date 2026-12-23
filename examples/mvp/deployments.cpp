// Use case: one program for every deployment.
//
// vehicle_state publishes the wheel speeds and the drive mode; dashboard shows them (apps/*/io.lua). This
// program is built twice, with no #if: for deployment base and for deployment premium (CMakeLists.txt). A base
// vehicle has no drive modes: base declares no channel vehicle/drive_mode. So in its build, mode_out and
// mode_shown are unconnected ends: an UnconnectedWriter and an UnconnectedReader. They compile like the other
// ends and are ok(), but give no loan and no sample. In premium they are connected, and the drive mode also
// goes to the data logger: a placeholder channel, which zidl checks and generates no code for yet.
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

#include "dashboard/io.hpp"
#include "vehicle_state/io.hpp"

using namespace std::chrono_literals;

namespace {

const char *name(demo::DriveMode::Mode mode) {
  switch (mode) {
  case demo::DriveMode::Mode::kParked:
    return "parked";
  case demo::DriveMode::Mode::kManual:
    return "manual";
  case demo::DriveMode::Mode::kAssisted:
    return "assisted";
  }
  return "unknown";
}

int show(const zc::idl::Options &options) {
  dashboard::Io io(options); // connects the ends that this deployment connects
  if (!io.ok())
    return 1;

  auto       speed = io.speed_shown.wait_for(2s);
  const bool modes = io.mode_shown.connected();
  auto mode = modes ? io.mode_shown.wait_for(2s) : io.mode_shown.take(); // unconnected: nothing

  const std::string_view deployment = dashboard::Io::kDeployment;
  std::printf("%.*s: %.1f m/s, drive mode %s\n", static_cast<int>(deployment.size()),
              deployment.data(), speed ? static_cast<double>(speed->speed.fl) : 0.0,
              mode    ? name(mode->mode)
              : modes ? "missing"
                      : "not in this vehicle");
  return speed && (modes ? static_cast<bool>(mode) : !mode) ? 0 : 1;
}

// Publishes the state every 10 ms until the dashboard is done. The loan of an unconnected end is empty.
int publish_state(pid_t dashboard_pid, const zc::idl::Options &options) {
  vehicle_state::Io io(options);
  if (!io.ok())
    return 1;

  int           status  = 0;
  std::uint32_t counter = 0;
  while (::waitpid(dashboard_pid, &status, WNOHANG) ==
         0) { // the dashboard stops after 4 s at the latest
    ++counter;
    if (auto speed = io.speed_out.loan()) {
      speed->stamp   = zc::idl::monotonic_ns();
      speed->speed   = demo::PerWheel{13.9f, 13.9f, 13.8f, 13.9f};
      speed->health  = demo::WheelSpeed::Health::kOk;
      speed->counter = counter;
      (void)io.speed_out.publish(std::move(speed));
    }
    if (auto mode = io.mode_out.loan()) { // premium only
      mode->stamp   = zc::idl::monotonic_ns();
      mode->mode    = demo::DriveMode::Mode::kAssisted;
      mode->counter = counter;
      (void)io.mode_out.publish(std::move(mode));
    }
    std::this_thread::sleep_for(10ms);
  }
  return WIFEXITED(status) ? WEXITSTATUS(status) : 1;
}

} // namespace

int main() {
  zc::idl::Options options;
  options.topic_prefix = "/mvp" + std::to_string(::getpid());
  options.same_user    = true;

  const pid_t dashboard_pid = ::fork();
  if (dashboard_pid == 0)
    std::exit(show(options));
  return publish_state(dashboard_pid, options);
}
