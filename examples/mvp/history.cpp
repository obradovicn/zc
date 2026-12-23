// Use case: a reader that starts late, and still learns the last changes.
//
// The drive mode changes rarely (idl/demo.lua: DriveMode). In deployment history the channel keeps the last
// three samples (history = 3). The Writer keeps copies of them in its own memory, and gives them to every
// subscriber that joins later, oldest first, before any new sample. For this it has one loan more; the pool
// does not grow by three. The reader asks for queue delivery, to get every change in order. Here the writer
// publishes five changes before the reader starts, and a sixth after it joined.
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

#include "mode_reader/io.hpp"
#include "mode_writer/io.hpp"

using namespace std::chrono_literals;

namespace {

using Channel = history::VehicleDriveMode;
static_assert(Channel::kHistory == 3, "the last three changes, for readers that start late");
static_assert(Channel::kWorking == 2, "one loan more, to give the history");

using Mode = demo::DriveMode::Mode;

int read_changes(int started, const zc::idl::Options &options) {
  char five = 0;
  if (::read(started, &five, 1) != 1) // starts after the fifth change
    return 1;

  mode_reader::Io io(options);
  if (!io.ok())
    return 1;

  std::uint32_t got[6] = {};
  unsigned      n      = 0;
  while (n < 6) {
    auto change = io.mode_changes.wait_for(2s);
    if (!change)
      break;
    got[n++] = change->counter;
    if (change->counter == 6)
      break;
  }

  std::printf("started after change 5; got changes");
  for (unsigned i = 0; i < n; ++i)
    std::printf(" %u", got[i]);
  std::printf("\n");
  return n == 4 && got[0] == 3 && got[1] == 4 && got[2] == 5 && got[3] == 6 ? 0 : 1;
}

bool publish(mode_writer::Io &io, std::uint32_t counter, Mode mode) {
  auto change = io.modes.loan();
  if (!change)
    return false;
  change->stamp   = zc::idl::monotonic_ns();
  change->mode    = mode;
  change->counter = counter;
  (void)io.modes.publish(std::move(change)); // keeps it, and gives the history to new readers first
  return true;
}

int write_changes(int started, const zc::idl::Options &options) {
  mode_writer::Io io(options);
  const Mode      modes[] = {Mode::kParked, Mode::kManual, Mode::kAssisted, Mode::kManual,
                             Mode::kAssisted};
  for (std::uint32_t i = 1; i <= 5; ++i)
    if (!publish(io, i, modes[i - 1])) // nobody reads yet: the Writer keeps the last three
      return 1;
  if (::write(started, "5", 1) != 1)
    return 1;

  for (int i = 0; i < 2000 && io.modes.publisher().serving() == 0; ++i) {
    io.collect(); // admits the reader, and gives it changes 3, 4 and 5
    std::this_thread::sleep_for(1ms);
  }
  return publish(io, 6, Mode::kParked) ? 0 : 1;
}

} // namespace

int main() {
  zc::idl::Options options;
  options.topic_prefix = "/mvp" + std::to_string(::getpid());
  options.same_user    = true;

  int started[2];
  if (::pipe(started) != 0)
    return 1;

  const pid_t reader = ::fork();
  if (reader == 0)
    std::exit(read_changes(started[0], options));

  const int written = write_changes(started[1], options);
  int       status  = 0;
  ::waitpid(reader, &status, 0);
  return written == 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 1;
}
