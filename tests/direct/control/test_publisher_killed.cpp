// A publisher process that is killed can't say goodbye: its block still says "serving", and nobody wakes
// its subscribers. They find out by themselves, whether they wait, poll or only take, and only after they
// got everything that was delivered. A publisher that merely hangs is not taken for dead.
#include <signal.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <string>

#include "direct/support.hpp"
#include "testing.hpp"
#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"

using namespace zt::direct;
using namespace std::chrono_literals;
namespace px = zc::direct::posix;

namespace {

using Clock  = std::chrono::steady_clock;
using Server = px::TopicServer<Wide>;
using Client = px::TopicClient<Wide>;

// A process with the publisher: sends `samples` once a subscriber is served, then only does its housekeeping.
class PublisherProcess {
public:
  PublisherProcess(const std::string &topic, std::uint32_t samples) : pid_(::fork()) {
    if (pid_ == 0) {
      ::prctl(PR_SET_PDEATHSIG, SIGKILL); // never outlives the test
      run(topic, samples);
    }
  }
  ~PublisherProcess() { signal(SIGKILL); }

  void signal(int number) {
    if (pid_ <= 0)
      return;
    ::kill(pid_, number);
    if (number == SIGKILL || number == SIGTERM) {
      ::waitpid(pid_, nullptr, 0);
      pid_ = 0;
    }
  }

private:
  [[noreturn]] static void run(const std::string &topic, std::uint32_t samples) {
    static volatile sig_atomic_t asked_to_stop = 0;
    ::signal(SIGTERM, [](int) { asked_to_stop = 1; });
    {
      Server::Options o;
      o.poll_every = 1;
      Server server(topic, o);
      auto   pub = server.publisher();
      while (pub.serving() == 0 && asked_to_stop == 0)
        pub.collect();
      for (std::uint32_t v = 1; v <= samples; ++v)
        (void)send(pub, v);
      while (asked_to_stop == 0) {
        pub.collect();
        ::usleep(500);
      }
    }
    ::_exit(0);
  }

  pid_t pid_;
};

std::string topic(const char *name) {
  return "/test/killed_" + std::string(name) + std::to_string(::getpid());
}

Client::Options options(Delivery delivery, bool wakeups) {
  Client::Options o;
  o.subscriber.delivery = delivery;
  o.subscriber.wakeups  = wakeups;
  return o;
}

template <class Done> Clock::duration time_until(Done done) {
  const auto start = Clock::now();
  while (!done() && Clock::now() - start < 3s) {
  }
  return Clock::now() - start;
}

} // namespace

ZT_TEST(killed_publisher_is_noticed_in_one_long_wait) {
  for (const bool wakeups : {true, false}) {
    const auto       name = topic("wait");
    PublisherProcess publisher(name, 3);
    Client           client(name, options(Delivery::kQueue, wakeups));
    auto            &sub = client.subscriber();
    ZT_CHECK(client.ok());
    for (std::uint32_t v = 1; v <= 3; ++v) {
      ZT_CHECK(sub.wait_for(2s));
      if (v == 3)
        publisher.signal(SIGKILL); // what it delivered is still there
      const auto s = sub.take();
      ZT_CHECK(s && value_of(*s) == v && sub.state() == SubscriberState::kServing);
    }
    const auto start = Clock::now();
    ZT_CHECK(!sub.wait_for(10s) && sub.state() == SubscriberState::kPublisherGone);
    ZT_CHECK(Clock::now() - start < 1s);
    ZT_CHECK(!sub.wait_for(10s) && !sub.take()); // and again: at once
    ZT_CHECK(Clock::now() - start < 1s);
  }
}

ZT_TEST(killed_publisher_is_noticed_while_asleep) {
  const auto       name = topic("asleep");
  PublisherProcess publisher(name, 1);
  Client           client(name, options(Delivery::kLatest, true));
  auto            &sub = client.subscriber();
  ZT_CHECK(client.ok() && sub.wait_for(2s) && sub.take());

  const pid_t killer = ::fork(); // sleeps longer than one look takes
  if (killer == 0) {
    ::usleep(250000);
    publisher.signal(SIGKILL); // not its child, so waitpid() returns at once
    ::_exit(0);
  }
  const auto start = Clock::now();
  ZT_CHECK(!sub.wait_for(10s) && sub.state() == SubscriberState::kPublisherGone);
  const auto took = Clock::now() - start;
  ZT_CHECK(took >= 240ms && took < 1500ms);
  ::waitpid(killer, nullptr, 0);
}

ZT_TEST(killed_publisher_is_noticed_in_many_short_waits) {
  const auto       name = topic("short");
  PublisherProcess publisher(name, 1);
  Client           client(name, options(Delivery::kQueue, true));
  auto            &sub = client.subscriber();
  ZT_CHECK(client.ok() && sub.wait_for(2s) && sub.take() && !sub.wait_for(1ms));
  publisher.signal(SIGKILL);
  ZT_CHECK(time_until([&] {
             (void)sub.wait_for(1ms);
             return sub.state() == SubscriberState::kPublisherGone;
           }) < 1s);
}

ZT_TEST(killed_publisher_is_noticed_without_ever_waiting) {
  for (const auto delivery : {Delivery::kQueue, Delivery::kLatest}) {
    const auto       name = topic("take");
    PublisherProcess publisher(name, 1);
    Client           client(name, options(delivery, false));
    auto            &sub = client.subscriber();
    ZT_CHECK(client.ok() && time_until([&] { return bool(sub.take()); }) < 2s);
    publisher.signal(SIGKILL);
    ZT_CHECK(time_until([&] {
               return !sub.take() && sub.state() == SubscriberState::kPublisherGone;
             }) < 1s);
  }
}

ZT_TEST(killed_publisher_is_not_gone_before_everything_was_taken) {
  const auto       name = topic("rest");
  PublisherProcess publisher(name, 1);
  Client           client(name, options(Delivery::kQueue, true));
  auto            &sub = client.subscriber();
  ZT_CHECK(client.ok() && sub.wait_for(2s));
  publisher.signal(SIGKILL);
  const auto until = Clock::now() + 250ms;
  while (Clock::now() < until) // looks at the publisher more than once
    ZT_CHECK(sub.refresh() == SubscriberState::kServing);
  ZT_CHECK(sub.take() && sub.refresh() == SubscriberState::kPublisherGone);
}

ZT_TEST(killed_publisher_does_not_take_a_held_sample_away) {
  const auto       name = topic("held");
  PublisherProcess publisher(name, 2);
  Client           client(name, options(Delivery::kQueue, true));
  auto            &sub = client.subscriber();
  ZT_CHECK(client.ok() && sub.wait_for(2s));
  const auto held = sub.take();
  ZT_CHECK(sub.wait_for(2s)); // the second one is there
  publisher.signal(SIGKILL);
  ZT_CHECK(sub.wait_for(2s) && sub.take()->seq() == 2);
  ZT_CHECK(!sub.wait_for(2s) && sub.state() == SubscriberState::kPublisherGone);
  ZT_CHECK(value_of(*held) == 1 && held->seq() == 1);
}

ZT_TEST(killed_publisher_that_had_not_admitted_the_subscriber_yet) {
  const auto  name  = topic("early");
  const pid_t child = ::fork();
  if (child == 0) {
    ::prctl(PR_SET_PDEATHSIG, SIGKILL);
    Server::Options o;
    o.poll_every = 1;
    Server server(name, o);
    auto   pub = server.publisher();
    while (server.clients() == 0)
      server.serve(pub); // hands out the objects, never admits anybody
    ::usleep(20000);
    ::raise(SIGKILL);
  }
  Client client(name, options(Delivery::kQueue, true));
  auto  &sub = client.subscriber();
  ZT_CHECK(client.ok() && sub.state() == SubscriberState::kJoining);
  const auto start = Clock::now();
  ZT_CHECK(!sub.wait_for(10s) && sub.state() == SubscriberState::kPublisherGone);
  ZT_CHECK(Clock::now() - start < 1s);
  ::waitpid(child, nullptr, 0);
}

ZT_TEST(hanging_publisher_is_not_taken_for_dead) {
  const auto       name = topic("hangs");
  PublisherProcess publisher(name, 1);
  Client           client(name, options(Delivery::kQueue, true));
  auto            &sub = client.subscriber();
  ZT_CHECK(client.ok() && sub.wait_for(2s) && sub.take());
  publisher.signal(SIGSTOP);
  ZT_CHECK(!sub.wait_for(350ms) && sub.state() == SubscriberState::kServing);
  for (int i = 0; i < 1000; ++i)
    (void)sub.take();
  ZT_CHECK(sub.state() == SubscriberState::kServing && client.publisher_alive());
  publisher.signal(SIGCONT);
}

ZT_TEST(publisher_that_stops_normally_still_wakes_its_subscribers) {
  const auto       name = topic("stops");
  PublisherProcess publisher(name, 1);
  Client           client(name, options(Delivery::kQueue, true));
  auto            &sub = client.subscriber();
  ZT_CHECK(client.ok() && sub.wait_for(2s) && sub.take());
  publisher.signal(SIGTERM);
  ZT_CHECK(!sub.wait_for(10s) && sub.state() == SubscriberState::kPublisherGone);
}

ZT_TEST(subscriber_joins_the_next_publisher_after_a_kill) {
  const auto name = topic("next");
  for (int round = 0; round < 3; ++round) {
    PublisherProcess publisher(name, 1);
    Client           client(name, options(Delivery::kQueue, true));
    auto            &sub = client.subscriber();
    ZT_CHECK(client.ok() && sub.wait_for(2s) && sub.take()->seq() == 1);
    publisher.signal(SIGKILL);
    ZT_CHECK(!sub.wait_for(2s) && sub.state() == SubscriberState::kPublisherGone);
  }
}
