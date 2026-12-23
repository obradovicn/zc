// Use case: only the processes of the slot table may subscribe.
//
// Deployment slot_table says which process runs which app, under which uid (deploy/slot_table.lua). From it
// zidl derives the channel's slot table: uid 61002, the uid of speed_reader, may join in slot 0. The Writer
// gives its server an access rule that admits only the uids of the table. The server applies it to the uid of
// the peer's socket, before it sends any memory: a process under another uid gets no file descriptor, so it
// cannot map the pool. Here every process runs under the user who runs the program, so the reader is refused.
// Options::same_user, the setting for tests, also admits that user; then the reader gets its sample.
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

namespace {

using Channel = slot_table::ChassisWheelSpeed;
static_assert(Channel::kSlotTable.size() == 1 && Channel::kSlotTable[0].uid == 61002 &&
                  Channel::kSlotTable[0].slot == 0,
              "only the uid of speed_reader, in slot 0");
static_assert(speed_reader::SpeedInSetup::kSlot == 0, "the generated Reader asks for its own slot");

constexpr int kRefused = 2;

bool in_table(unsigned uid) {
  for (const zc::idl::SlotByUid &s : Channel::kSlotTable)
    if (s.uid == uid)
      return true;
  return false;
}

int read_speed(const zc::idl::Options &options) {
  speed_reader::Io io(options);
  if (!io.ok()) {
    std::printf("  uid %u: refused, %s\n", ::geteuid(), io.error().c_str());
    return io.speed_in.status() == zc::direct::posix::Handshake::kDenied ? kRefused : 1;
  }
  auto speed = io.speed_in.wait_for(2s);
  std::printf("  uid %u: admitted in slot %u, %.1f m/s\n", ::geteuid(),
              io.speed_in.subscriber().slot(), speed ? static_cast<double>(speed->speed.fl) : 0.0);
  return speed ? 0 : 1;
}

// The writer serves the reader, a process of its own, and publishes once it is admitted.
int run(const zc::idl::Options &options) {
  std::fflush(stdout); // or the child prints what is still buffered again
  const pid_t reader = ::fork();
  if (reader == 0)
    std::exit(read_speed(options));

  speed_writer::Io io(options);
  bool             sent   = false;
  int              status = 0;
  while (::waitpid(reader, &status, WNOHANG) == 0) { // the reader stops after 2 s at the latest
    io.collect(); // serves the reader's hello: admits or refuses it
    if (!sent && io.speeds.publisher().serving() != 0) {
      if (auto loan = io.speeds.loan()) {
        loan->stamp   = zc::idl::monotonic_ns();
        loan->speed   = demo::PerWheel{27.8f, 27.8f, 27.7f, 27.9f};
        loan->health  = demo::WheelSpeed::Health::kOk;
        loan->counter = 1;
        sent          = static_cast<bool>(io.speeds.publish(std::move(loan)));
      }
    }
    std::this_thread::sleep_for(1ms);
  }
  return WIFEXITED(status) ? WEXITSTATUS(status) : 1;
}

} // namespace

int main() {
  const std::string prefix = "/mvp" + std::to_string(::getpid());
  zc::idl::Options  vehicle; // the rule in the vehicle: the slot table only
  vehicle.topic_prefix  = prefix + "a";
  zc::idl::Options test = vehicle; // the rule for tests: this user too, in any slot
  test.topic_prefix     = prefix + "b";
  test.same_user        = true;

  std::printf("the slot table only:\n");
  const int  refused = run(vehicle);
  const bool listed  = in_table(::geteuid()); // then this user may join anyway
  std::printf("the slot table, and this user:\n");
  const int admitted = run(test);
  return (refused == kRefused || (listed && refused == 0)) && admitted == 0 ? 0 : 1;
}
