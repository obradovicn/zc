// Sleeping until any of several subscribers has something to do. The topics may
// have different configurations, and come from threads and processes alike.
//
//   WaitSet<>      set;
//   const unsigned cam = set.add(camera), imu = set.add(motion); // Options::wakeups = true
//   for (;;) {
//     const auto woken = set.wait_for(100ms);
//     if (woken.is_ready(cam))
//       while (auto s = camera.take()) ...
//     if (woken.is_ready(imu))
//       while (auto s = motion.take()) ...
//     if (woken.has_ended(cam)) ... // its publisher is gone: told once
//   }
//
// It is WakeProtocol::sleep() (see wake_protocol.hpp) for several subscribers:
// all of them announce that they may sleep, all are looked at once more, and only
// then the thread sleeps, on all their wake words together. The argument there
// holds for each subscriber by itself. Publishers notice no difference.
//
// Threading: the set belongs to one thread, the one that owns its subscribers.
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>

#include "zc/direct/communication/subscriber.hpp"
#include "zc/direct/control/subscriber_state.hpp"
#include "zc/direct/posix/futex_waitv.hpp"

namespace zc::direct {

template <unsigned kMax = 16> class WaitSet {
  static_assert(kMax >= 1 && kMax <= 64, "one bit per subscriber");

public:
  // add() did not take the subscriber.
  static constexpr unsigned kNotAdded = ~0u;

  // Bit i stands for the subscriber that add() gave number i.
  struct Woken {
    std::uint64_t ready = 0; // a sample waits to be taken
    std::uint64_t ended = 0; // will never deliver again, see its state(). Reported once.

    bool     is_ready(unsigned i) const { return i < kMax && (ready >> i & 1) != 0; }
    bool     has_ended(unsigned i) const { return i < kMax && (ended >> i & 1) != 0; }
    explicit operator bool() const { return (ready | ended) != 0; }
  };

  WaitSet()                           = default;
  WaitSet(const WaitSet &)            = delete;
  WaitSet &operator=(const WaitSet &) = delete;

  // The subscriber's number in the set. kNotAdded when it was made without
  // Options::wakeups (its publisher would never wake it), is in the set already, or
  // the set is full. Remove a subscriber before it is destroyed.
  template <class Cfg> unsigned add(Subscriber<Cfg> &sub) {
    if (!sub.opts_.wakeups || find(&sub) != kNotAdded)
      return kNotAdded;

    const unsigned i = find(nullptr);
    if (i == kNotAdded)
      return kNotAdded;

    Entry &e = entries_[i];
    e.sub    = &sub;
    e.look   = &look<Cfg>;

    e.look_for_publisher = [](void *p, Clock::time_point now) {
      static_cast<Subscriber<Cfg> *>(p)->look_for_publisher(now);
    };
    if (sub.state() != SubscriberState::kRefused) { // else it may have no objects
      e.wake     = &sub.w_.block->slots[sub.w_.slot].wake;
      e.sleeping = &sub.w_.own->sleeping;
    }
    live_ |= std::uint64_t{1} << i;
    return i;
  }

  // False when it is not in the set. Its number may be given out again.
  template <class Cfg> bool remove(Subscriber<Cfg> &sub) {
    const unsigned i = find(&sub);
    if (i == kNotAdded)
      return false;

    live_ &= ~(std::uint64_t{1} << i);
    entries_[i] = Entry{};
    return true;
  }

  // Subscribers that can still deliver, as far as wait_for() has noticed.
  unsigned live() const { return static_cast<unsigned>(__builtin_popcountll(live_)); }

  // Blocks until a subscriber is ready or has ended, at most `timeout`; tells
  // about all of them. Returns at once while a sample waits, so take what is
  // there. Nothing is set when the time ran out, or no live subscriber is left.
  //
  // A publisher process that is killed wakes nobody, but the set looks for it now and
  // then: has_ended() tells it too, 0.2 seconds later at most.
  Woken wait_for(std::chrono::nanoseconds timeout) {
    Woken w = scan();
    if (!w && live_ != 0 && timeout.count() > 0) {
      now_             = Clock::now();
      const auto until = after(timeout);
      for (bool more = true; !w && more;) {
        announce();
        w = scan(); // from here on every publisher would wake us
        if (!w)
          more = sleep(until);
        retract();
        if (!w)
          w = scan();
      }
    }
    live_ &= ~w.ended;
    return w;
  }

private:
  using Clock = std::chrono::steady_clock;

  static constexpr std::chrono::milliseconds kLookEvery{100}; // Subscriber::kLookForPublisher

  enum class Look { kIdle, kReady, kJoining, kEnded };

  struct Entry {
    void                             *sub          = nullptr;
    Look                            (*look)(void *) = nullptr;
    void (*look_for_publisher)(void *, Clock::time_point) = nullptr;
    const std::atomic<std::uint32_t> *wake         = nullptr;
    std::atomic<std::uint32_t>       *sleeping     = nullptr;
  };

  template <class Cfg> static Look look(void *p) {
    auto &sub = *static_cast<Subscriber<Cfg> *>(p);
    if (sub.leaving_)
      return Look::kEnded; // take() gives nothing any more
    if (sub.has_sample())
      return Look::kReady;

    // One load while serving. It may find that the publisher has admitted us, or
    // has stopped, with samples delivered before that.
    const SubscriberState s = sub.refresh();
    if (sub.has_sample())
      return Look::kReady;
    if (s == SubscriberState::kServing)
      return Look::kIdle;
    return s == SubscriberState::kJoining ? Look::kJoining : Look::kEnded;
  }

  Woken scan() {
    Woken w;
    joining_ = false;
    for_each_live([&](unsigned i) {
      const Look l = entries_[i].look(entries_[i].sub);
      w.ready |= std::uint64_t{l == Look::kReady} << i;
      w.ended |= std::uint64_t{l == Look::kEnded} << i;
      joining_ |= l == Look::kJoining;
    });
    return w;
  }

  void announce() {
    count_ = 0;
    for_each_live([&](unsigned i) {
      words_[count_++] = {entries_[i].wake, entries_[i].wake->load(std::memory_order_acquire)};
      entries_[i].sleeping->store(1, std::memory_order_relaxed);
    });
    std::atomic_thread_fence(std::memory_order_seq_cst); // pairs with WakeProtocol::wake()
  }

  void retract() {
    for_each_live([&](unsigned i) { entries_[i].sleeping->store(0, std::memory_order_relaxed); });
  }

  // False when `until` has come. Two things happen without anybody waking us. Joining
  // takes steps on both sides: look again every millisecond meanwhile. And a
  // publisher's process may be killed: look for it now and then.
  bool sleep(Clock::time_point until) {
    const auto end = std::min(until, after(joining_ ? std::chrono::milliseconds(1) : kLookEvery));
    if (detail::futex_wait_any(words_, count_, end))
      return true;

    now_ = end; // it is that late, at least
    for_each_live([&](unsigned i) { entries_[i].look_for_publisher(entries_[i].sub, now_); });
    return end != until;
  }

  Clock::time_point after(std::chrono::nanoseconds time) const {
    return time > Clock::time_point::max() - now_
               ? Clock::time_point::max()
               : now_ + std::chrono::duration_cast<Clock::duration>(time);
  }

  template <class F> void for_each_live(F &&f) const {
    for (std::uint64_t m = live_; m != 0; m &= m - 1)
      f(static_cast<unsigned>(__builtin_ctzll(m)));
  }

  unsigned find(const void *sub) const {
    for (unsigned i = 0; i < kMax; ++i)
      if (entries_[i].sub == sub)
        return i;
    return kNotAdded;
  }

  Entry            entries_[kMax];
  detail::WaitWord words_[kMax];
  unsigned         count_   = 0;
  std::uint64_t    live_    = 0;
  bool             joining_ = false;

  Clock::time_point now_{}; // while waiting: a time that has come, to read the clock less often
};

} // namespace zc::direct
