// Processes: what the memory protection guarantees, observed from real
// subscriber processes.
#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>

#include "direct/support.hpp"
#include "testing.hpp"
#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

using namespace zt::direct;
namespace px = zc::direct::posix;

namespace {

constexpr int kFaulted = 77;

// Runs `f` in a child process; a memory fault there becomes exit code 77, so
// the result is the same with and without sanitizers.
template <class F> int in_child(F f) {
  const pid_t p = ::fork();
  if (p == 0) {
    struct sigaction sa {};
    sa.sa_handler = [](int) { ::_exit(kFaulted); };

    ::sigaction(SIGSEGV, &sa, nullptr);
    ::sigaction(SIGBUS, &sa, nullptr);

    ::_exit(f());
  }

  int status = 0;
  ::waitpid(p, &status, 0);
  return WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
}

std::string unique_topic(const char *base) {
  return std::string("/test/") + base + "_" + std::to_string(::getpid());
}

px::TopicServer<Small>::Options fast_server() {
  px::TopicServer<Small>::Options o;
  o.poll_every = 1;
  return o;
}

// Serves the topic until `done` holds or two seconds passed.
template <class Pred> bool serve_until(Publisher<Small> &pub, Pred done) {
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!done()) {
    if (std::chrono::steady_clock::now() > until)
      return false;
    pub.collect();
    ::usleep(200);
  }
  return true;
}

} // namespace

ZT_TEST(posix_a_received_object_can_be_neither_resized_nor_written) {
  px::Fd rw = px::create_sealed("zc/test#object", 4096);
  px::Fd ro = px::reopen_read_only(rw);
  ZT_CHECK(rw && ro);

  ZT_CHECK(::ftruncate(rw.get(), 0) != 0 && ::ftruncate(ro.get(), 0) != 0); // sealed
  ZT_CHECK(::mmap(nullptr, 4096, PROT_READ | PROT_WRITE, MAP_SHARED, ro.get(), 0) == MAP_FAILED);

  px::Mapping m = px::Mapping::map(ro, 4096, px::Access::kReadOnly);
  ZT_CHECK(m && ::mprotect(m.get(), 4096, PROT_READ | PROT_WRITE) != 0);
  ZT_CHECK(in_child([&] {
             static_cast<volatile char *>(m.get())[0] = 1;
             return 0;
           }) == kFaulted);

  px::Fd unsealed(::memfd_create("zc/test#unsealed", MFD_CLOEXEC));
  ZT_CHECK(::ftruncate(unsealed.get(), 4096) == 0);
  ZT_CHECK(!px::Mapping::map(unsealed, 4096, px::Access::kReadOnly)); // could still shrink
}

ZT_TEST(posix_a_subscriber_process_reads_in_place_and_cannot_write_anything_shared) {
  const std::string topic = unique_topic("isolation");

  // Fork first: a real subscriber is a program of its own and inherits nothing
  // from the publisher's address space.
  const pid_t child = ::fork();
  if (child == 0) {
    px::TopicClient<Small> client(topic);
    if (!client.ok())
      ::_exit(2);

    auto &sub = client.subscriber();
    if (!sub.wait_for(std::chrono::seconds(2)))
      ::_exit(3);

    auto s = sub.take();
    if (!s || value_of(*s) != 41)
      ::_exit(4);

    // The kernel's view: the publisher's objects are read-only here, and the
    // only writable ones are this subscriber's block and its slot's mailbox
    // (include_v2/, layout version 4, has no mailbox).
    int read_only = 0, writable = 0, foreign_writable = 0;
    if (FILE *maps = std::fopen("/proc/self/maps", "r")) {
      char line[512];
      while (std::fgets(line, sizeof line, maps)) {
        if (std::strstr(line, topic.c_str() + 1) == nullptr)
          continue;
        char perms[8] = {};
        std::sscanf(line, "%*s %7s", perms);
        const bool w = perms[1] == 'w';
        if (std::strstr(line, "#block") || std::strstr(line, "#pool"))
          (w ? foreign_writable : read_only) += 1;
        else if (std::strstr(line, "#sub") || std::strstr(line, "#mailbox"))
          writable += w ? 1 : 0;
      }
      std::fclose(maps);
    }

    const int own = kLayoutVersion < 4 ? 2 : 1;
    if (read_only != 2 || writable != own || foreign_writable != 0)
      ::_exit(5);

    const int pool  = in_child([&] {
      const_cast<std::uint8_t *>(s->data())[0] = 0xFF; // a sample others read
      return 0;
    });
    const int block = in_child([&] {
      auto *b = const_cast<Publisher<Small>::Block *>(client.block());
      b->slots[1].avail.idx.store(40000); // another subscriber's ring
      return 0;
    });

    ::_exit(pool == kFaulted && block == kFaulted ? 0 : 6);
  }

  px::TopicServer<Small> server(topic, fast_server());
  ZT_CHECK(server.ok());
  auto pub = server.publisher(OnMisuse::kCount);

  ZT_CHECK(serve_until(pub, [&] { return pub.serving() != 0; }));
  ZT_CHECK(send(pub, 41).receivers == 1);

  int status = 0;
  ZT_CHECK(serve_until(pub, [&] { return ::waitpid(child, &status, WNOHANG) == child; }));
  ZT_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);

  ZT_CHECK(serve_until(pub, [&] { return pub.slot_free(0); }));
  ZT_CHECK(pub.free_buffers() == 5 && pub.check_invariants());
}

ZT_TEST(posix_a_killed_subscriber_process_is_reset_by_a_verified_proof) {
  const std::string topic = unique_topic("crash");

  const pid_t child = ::fork();
  if (child == 0) {
    px::TopicClient<Small> client(topic);
    auto                  &sub = client.subscriber();

    std::optional<Subscriber<Small>::Sample> held[2];
    for (auto &h : held) {
      while (!(h = sub.take()))
        sub.wait_for(std::chrono::milliseconds(10));
    }

    ::kill(::getpid(), SIGKILL); // dies holding its whole grant, never leaves
    ::_exit(9);
  }

  px::TopicServer<Small> server(topic, fast_server());
  auto                   pub = server.publisher(OnMisuse::kCount);

  ZT_CHECK(serve_until(pub, [&] { return pub.serving() != 0; }));
  for (std::uint32_t i = 1; i <= 2; ++i)
    (void)send(pub, i);
  ZT_CHECK(serve_until(pub, [&] { return pub.held(0) == 2 && pub.stats(0).returned == 0; }));

  int status = 0;
  ::waitpid(child, &status, 0);
  ZT_CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);

  ZT_CHECK(serve_until(pub, [&] { return pub.slot_free(0); })); // pidfd: proven dead
  ZT_CHECK(pub.held(0) == 0 && pub.free_buffers() == 5 && pub.check_invariants());

  const pid_t next = ::fork(); // a replacement gets the slot and its samples
  if (next == 0) {
    px::TopicClient<Small> client(topic);
    auto                  &sub = client.subscriber();
    ::_exit(client.ok() && sub.wait_for(std::chrono::seconds(2)) && sub.take() ? 0 : 1);
  }

  ZT_CHECK(serve_until(pub, [&] { return pub.serving() != 0; }));
  (void)send(pub, 3);

  ZT_CHECK(serve_until(pub, [&] { return ::waitpid(next, &status, WNOHANG) == next; }));
  ZT_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

ZT_TEST(posix_a_subscriber_of_another_layout_type_or_beyond_the_slots_is_refused) {
  const std::string topic = unique_topic("refuse");

  px::TopicServer<Small>::Options o = fast_server();
  o.type_id                         = 0xABCD;
  px::TopicServer<Small> server(topic, o);
  auto                   pub = server.publisher(OnMisuse::kCount);

  auto connect = [&](auto make_client) {
    const pid_t c = ::fork();
    if (c == 0)
      ::_exit(static_cast<int>(make_client()));
    int status = 0;
    serve_until(pub, [&] { return ::waitpid(c, &status, WNOHANG) == c; });
    return static_cast<px::Handshake>(WEXITSTATUS(status));
  };

  ZT_CHECK(connect([&] {
             px::TopicClient<Small>::Options co;
             co.subscriber.type_id = 0x1111;
             return px::TopicClient<Small>(topic, co).status();
           }) == px::Handshake::kTypeMismatch);
  ZT_CHECK(connect([&] { return px::TopicClient<Wide>(topic).status(); }) ==
           px::Handshake::kLayoutMismatch);
  ZT_CHECK(connect([&] {
             px::TopicClient<Small>::Options co;
             co.slot = 7;
             return px::TopicClient<Small>(topic, co).status();
           }) == px::Handshake::kNoSlot);

  ZT_CHECK(px::TopicClient<Small>("/not/served_" + std::to_string(::getpid()),
                                  {{}, px::kAnySlot, std::chrono::milliseconds(20)})
               .status() == px::Handshake::kNoServer);
  ZT_CHECK(px::TopicClient<Small>("bad name").status() == px::Handshake::kBadName);
}

namespace {
struct Sealed {
  static constexpr unsigned      kSubscribers = 1, kGrant = 1, kWorking = 1;
  static constexpr std::uint16_t kRing          = 1;
  static constexpr std::size_t   kBufferSize    = zc::direct::kPageSize;
  static constexpr bool          kSealPublished = true;
};
} // namespace

ZT_TEST(posix_sealed_publishing_makes_a_published_buffer_read_only_for_the_publisher) {
  LocalDomain<Sealed> d("/test/sealed");
  auto                pub = d.publisher();
  auto                sub = d.subscribe(0);
  pump(pub, sub);

  auto          loan = pub.loan();
  std::uint8_t *data = loan.data();
  data[0]            = 1; // writable while loaned
  ZT_CHECK(pub.publish(std::move(loan), 64));

  ZT_CHECK(in_child([&] {
             data[0] = 2; // the application keeps a stale pointer and writes
             return 0;
           }) == kFaulted);

  auto s = sub.take();
  ZT_CHECK(s && s->data()[0] == 1);
}
