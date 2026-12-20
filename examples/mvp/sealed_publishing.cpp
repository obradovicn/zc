// Use case: the publishing application must not be able to change a sample once published.
//
// With kSealPublished, the publisher's own mapping of a buffer is read-only from publish() until the
// buffer is lent out again. A pointer the application kept into a published sample then faults
// instead of changing what subscribers are reading. It costs two mprotect() calls per sample, so it
// is meant for large samples; buffers must be a multiple of the page size.
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>

#include "zc/direct/direct.hpp"

namespace zd = zc::direct;

struct Cfg {
  static constexpr unsigned      kSubscribers   = 1;
  static constexpr unsigned      kGrant         = 2;
  static constexpr unsigned      kWorking       = 1;
  static constexpr std::uint16_t kRing          = 2;
  static constexpr std::size_t   kBufferSize    = 4096; // a multiple of the page size
  static constexpr bool          kSealPublished = true;
};

constexpr int kStoppedByMmu = 77;

int main() {
  zd::LocalDomain<Cfg> domain("/demo/image");
  zd::Publisher<Cfg>   pub = domain.publisher();
  zd::Subscriber<Cfg>  sub = domain.subscribe(0);
  while (sub.state() != zd::SubscriberState::kServing) {
    pub.collect();
    sub.refresh();
  }

  auto          loan  = pub.loan();
  std::uint8_t *stale = loan.data(); // a pointer the application should not keep
  stale[0]            = 1;           // writable while loaned
  (void)pub.publish(std::move(loan), Cfg::kBufferSize);

  // A late write through `stale`, in a child process so that the fault ends only the child.
  const pid_t child = ::fork();
  if (child == 0) {
    struct sigaction on_fault {};
    on_fault.sa_handler = [](int) { ::_exit(kStoppedByMmu); };
    ::sigaction(SIGSEGV, &on_fault, nullptr);

    *static_cast<volatile std::uint8_t *>(stale) = 2; // the buffer is read-only now
    ::_exit(0);
  }

  int status = 0;
  ::waitpid(child, &status, 0);
  const bool stopped = WIFEXITED(status) && WEXITSTATUS(status) == kStoppedByMmu;

  auto sample = sub.take();
  std::printf("late write %s; the subscriber reads %u\n",
              stopped ? "stopped by the MMU" : "NOT stopped", sample ? sample->data()[0] : 0u);
  return stopped && sample && sample->data()[0] == 1 ? 0 : 1;
}
