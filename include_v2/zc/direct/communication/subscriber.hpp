// The subscriber side of one slot of a direct topic: reads samples in place from the
// publisher's pool and gives them back.
//
// Threading: all methods, and Sample, belong to one thread (the subscriber's).
//
// This copy takes the place of include/zc/direct/communication/subscriber.hpp
// when include_v2/ comes before include/ on the include path. Two differences:
// WaitSet (communication/wait_set.hpp) is a friend, so that a thread can sleep
// on several subscribers at once; and latest delivery needs no mailbox that both
// sides write: see claim_offer().
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <optional>
#include <thread>
#include <utility>

#include "zc/direct/common/intrusive_list.hpp"
#include "zc/direct/common/misuse.hpp"
#include "zc/direct/communication/rx_ring.hpp"
#include "zc/direct/communication/wake_protocol.hpp"
#include "zc/direct/config/traits.hpp"
#include "zc/direct/control/subscriber_state.hpp"
#include "zc/direct/control/subscription.hpp"
#include "zc/direct/memory/checked_load.hpp"
#include "zc/direct/memory/layout.hpp"
#include "zc/direct/posix/coarse_clock.hpp"

namespace zc::direct {

template <unsigned kMax> class WaitSet;

struct SubscriberStats {
  std::uint64_t received = 0; // samples taken
  std::uint64_t skipped  = 0; // samples meant for it that it missed: dropped while the
                              // grant was full, or (latest) superseded

  std::uint64_t bad_descriptors = 0; // named no whole buffer: given back unread
  std::uint64_t out_of_order    = 0; // the slot's count did not increase
};

// What the publisher counts for this slot, read from its block: losses
// after the last sample taken show up here before they show up as skipped().
struct SlotCounters {
  std::uint64_t dropped    = 0;
  std::uint64_t superseded = 0;
};

struct CopyInfo {
  std::uint32_t size    = 0; // bytes of the sample (may exceed what was copied)
  std::uint64_t seq     = 0; // see Sample::seq()
  std::uint64_t skipped = 0;
};

template <class Cfg> class Subscriber {
  using Tr                             = Traits<Cfg>;
  using L                              = Layout<Cfg>;
  static constexpr std::uint16_t kRing = Tr::kRing;

public:
  using Block           = typename L::PublisherBlock;
  using Pool            = typename L::Pool;
  using SubscriberBlock = typename L::SubscriberBlock;

  struct Wiring {
    const Block     *block = nullptr; // read-only
    const Pool      *pool  = nullptr; // read-only
    SubscriberBlock *own   = nullptr; // this incarnation's, freshly constructed

    unsigned                          slot  = 0;
    std::uint32_t                     epoch = 0; // from Publisher::attach(), when already known
    const std::atomic<std::uint32_t> *epoch_source = nullptr; // ... or later

    void (*on_close)(void *context) = nullptr; // rendezvous bookkeeping
    void *context                   = nullptr;

    Refusal refusal = Refusal::kNone; // set by a rendezvous that cannot serve

    // False once the publisher's process has ended. A process that is killed cannot say
    // so in its block, but its rendezvous may know. Called with `context`, from the
    // subscriber's thread, at most every kLookForPublisher and only while nothing comes.
    bool (*publisher_alive)(const void *context) = nullptr;
  };

  static constexpr std::chrono::milliseconds kLookForPublisher{100};

  struct Options {
    Delivery      delivery = Delivery::kQueue;
    bool          wakeups  = false; // allow wait_for() to sleep
    std::uint64_t type_id  = 0;     // 0: accept any type

    // Zero-copy take() needs a publisher of at least this integrity; below it
    // only take_copy() is allowed (check the copy, never the shared buffer).
    Integrity zero_copy_integrity = Integrity::kQM;
    OnMisuse  on_misuse           = kDefaultOnMisuse;
  };

  // A sample read in place. Move-only; gives the buffer back when destroyed.
  // A Sample that outlives its Subscriber becomes empty.
  class Sample : private ListLink<Sample> {
  public:
    // Only a Subscriber makes samples (it constructs them in place).
    class Key {
      friend class Subscriber;
      Key() {}
    };
    Sample(Key, Subscriber *owner, std::uint16_t desc, const std::uint8_t *data, std::uint32_t size,
           std::uint64_t skipped)
        : owner_(owner), data_(data), size_(size), skipped_(skipped), desc_(desc) {
      owner_->live_.push_front(this);
    }

    Sample(Sample &&o) noexcept { take_over(o); }
    Sample &operator=(Sample &&o) noexcept {
      if (this != &o) {
        release();
        take_over(o);
      }
      return *this;
    }

    Sample(const Sample &)            = delete;
    Sample &operator=(const Sample &) = delete;
    ~Sample() { release(); }

    explicit            operator bool() const { return owner_ != nullptr; }
    const std::uint8_t *data() const { return data_; }
    std::uint32_t       size() const { return size_; }
    std::uint64_t       skipped() const { return skipped_; } // samples missed before it

    // The publisher's number of this sample, the same for every subscriber, whenever it
    // joined. A gap can also be a sample that was addressed to others: see skipped().
    // 0 when empty.
    std::uint64_t seq() const { return owner_ != nullptr ? owner_->seq_of(data_) : 0; }

    void release() {
      if (owner_ != nullptr)
        owner_->release(*this);
    }

  private:
    friend class Subscriber;
    friend class IntrusiveList<Sample>;

    void take_over(Sample &o) {
      owner_   = std::exchange(o.owner_, nullptr);
      data_    = std::exchange(o.data_, nullptr);
      size_    = o.size_;
      skipped_ = o.skipped_;
      desc_    = o.desc_;

      if (owner_ != nullptr)
        owner_->live_.replace(&o, this);
    }

    void detach() {
      owner_ = nullptr;
      data_  = nullptr;
      size_  = 0;
    }

    Subscriber *owner_ = nullptr;

    const std::uint8_t *data_    = nullptr;
    std::uint32_t       size_    = 0;
    std::uint64_t       skipped_ = 0;
    std::uint16_t       desc_    = 0;
  };

  Subscriber(const Wiring &w, const Options &o = Options{})
      : w_(w), opts_(o), misuse_(o.on_misuse), subscription_(terms(w, o)) {
    if (w.refusal != Refusal::kNone) {
      subscription_.refuse(w.refusal);
      return;
    }

    if (w.block == nullptr || w.pool == nullptr || w.own == nullptr || w.slot >= Tr::kSubscribers ||
        !L::check(*w.block) || !L::check(*w.pool) || !L::check(*w.own)) {
      subscription_.refuse(Refusal::kBadObjects);
      return;
    }

    const auto &shared = w.block->slots[w.slot];
    ring_.reset(shared.desc, &shared.avail, &w.own->used);

    subscription_.start(o.delivery, o.wakeups);
  }

  ~Subscriber() {
    live_.drain([](Sample &s) { s.detach(); }); // its buffer stays with us until we leave
    subscription_.announce_leave();
    if (w_.on_close != nullptr)
      w_.on_close(w_.context);
  }

  Subscriber(const Subscriber &)            = delete;
  Subscriber &operator=(const Subscriber &) = delete;

  // ---- data path -----------------------------------------------------------------

  // Queue delivery: the next sample in order. Latest delivery: the newest one.
  std::optional<Sample> take() {
    std::optional<Sample> out;
    Raw                   r;

    if (!subscription_.zero_copy_allowed())
      misuse_.report(Misuse::kZeroCopyForbidden);
    else if (take_raw(r))
      out.emplace(typename Sample::Key{}, this, r.desc, r.data, r.size, r.skipped);

    return out;
  }

  // Copies the next (queue) or newest (latest) sample into private memory and
  // gives the buffer back at once. The only way to read a publisher of lower
  // integrity than Options::zero_copy_integrity: check the copy, which the
  // publisher can no longer change.
  std::optional<CopyInfo> take_copy(void *destination, std::size_t capacity) {
    Raw r;
    if (!take_raw(r))
      return std::nullopt;

    const std::uint64_t seq = seq_of(r.data);
    std::memcpy(destination, r.data, std::min<std::size_t>(r.size, capacity));
    ring_.give_back(r.desc, r.size);
    return CopyInfo{r.size, seq, r.skipped};
  }

  bool has_sample() const {
    return subscription_.state() == SubscriberState::kServing && delivered_waiting();
  }

  // Blocks until a sample is there, at most `timeout`. Sleeps when joined with
  // Options::wakeups; polls otherwise. False when the time ran out or the
  // slot will never deliver again (see state()). A publisher process that was
  // killed is noticed too, after kLookForPublisher.
  bool wait_for(std::chrono::nanoseconds timeout) {
    if (has_sample()) // before the clock, which takes a microsecond on some machines
      return true;

    const auto until = std::chrono::steady_clock::now() + timeout;
    for (;;) {
      if (has_sample())
        return true;

      // One load while serving; notices a publisher that stopped meanwhile.
      if (refresh() != SubscriberState::kServing && state() != SubscriberState::kJoining)
        return false;
      if (has_sample())
        return true;

      const auto now = std::chrono::steady_clock::now();
      look_for_publisher(now);
      if (publisher_ended_)
        continue; // what it delivered can still be taken
      if (now >= until)
        return false;

      if (!opts_.wakeups || state() != SubscriberState::kServing) {
        std::this_thread::yield();
        continue;
      }

      const auto end = w_.publisher_alive != nullptr ? std::min(until, next_look_) : until;
      WakeProtocol<Cfg>::sleep(*w_.block, *w_.own, w_.slot, end - now, [&] {
        return !has_sample() && refresh() == SubscriberState::kServing;
      });
    }
  }

  // Leaves the slot. Deferred until every Sample is released, so that no
  // sample changes while it is still read.
  void leave() {
    if (live_.empty())
      subscription_.announce_leave();
    else
      leaving_ = true;
  }

  // ---- state -----------------------------------------------------------------------

  // Re-reads the lifecycle words. take() does this whenever it finds nothing. For those
  // who never wait it also looks for the publisher's process, by a cheap clock.
  SubscriberState refresh() {
    if ((++refreshed_ & look_mask_) == 0)
      look_for_publisher(detail::coarse_now());
    return subscription_.refresh([this] { return delivered_waiting(); });
  }

  SubscriberState state() const { return subscription_.state(); }
  Refusal         refusal() const { return subscription_.refusal(); }
  unsigned        slot() const { return w_.slot; }
  std::uint32_t   epoch() const { return subscription_.epoch(); }

  Delivery  delivery() const { return opts_.delivery; }
  Integrity publisher_integrity() const { return subscription_.publisher_integrity(); }
  bool      zero_copy_allowed() const { return subscription_.zero_copy_allowed(); }

  const SubscriberStats &stats() const { return stats_; }
  std::uint32_t          refused_releases() const { return ring_.refused(); }
  const MisuseLog       &misuse() const { return misuse_; }

  SlotCounters counters() const {
    if (w_.block == nullptr || w_.slot >= Tr::kSubscribers)
      return {};

    const auto &shared = w_.block->slots[w_.slot];
    return SlotCounters{shared.dropped.load(std::memory_order_relaxed),
                        shared.superseded.load(std::memory_order_relaxed)};
  }

private:
  template <unsigned kMax> friend class WaitSet;

  struct Raw {
    std::uint16_t       desc    = 0;
    const std::uint8_t *data    = nullptr;
    std::uint32_t       size    = 0;
    std::uint64_t       skipped = 0;
  };

  static typename Subscription<Cfg>::Terms terms(const Wiring &w, const Options &o) {
    typename Subscription<Cfg>::Terms t;
    t.block               = w.block;
    t.own                 = w.own;
    t.slot                = w.slot;
    t.epoch               = w.epoch;
    t.epoch_source        = w.epoch_source;
    t.type_id             = o.type_id;
    t.zero_copy_integrity = o.zero_copy_integrity;
    return t;
  }

  // The publisher's number of the sample at `data`, which we hold. Only looked up when
  // somebody asks: it is on a cache line that take() has no need for.
  std::uint64_t seq_of(const std::uint8_t *data) const {
    const auto at = data - w_.pool->buffers[0].bytes;
    return load_once(w_.block->seq[static_cast<std::size_t>(at) / sizeof(typename L::Buffer)]);
  }

  // Something delivered to this incarnation waits to be taken.
  bool delivered_waiting() const {
    if (opts_.delivery == Delivery::kQueue)
      return ring_.has_posted();

    const auto         &slot = w_.block->slots[w_.slot];
    const std::uint64_t o    = slot.offer.load(std::memory_order_acquire);
    if (doubt_ != 0) {
      if (o == (doubt_ | kClosing))
        return false; // the publisher is about to decide
      if (slot.granted.load(std::memory_order_relaxed) == doubt_)
        return true;
    }
    return may_claim(o);
  }

  bool may_claim(std::uint64_t offer) const {
    return offer != 0 && (offer & kClosing) == 0 && offer != claimed_;
  }

  // Latest delivery: gets the offered sample. SlotTx::settle_offer() is the other side and says why this
  // works. The publisher can replace the offer while we claim it; then we try the next one, but not for
  // ever: a publisher that does nothing else must not keep us here. False: nothing for us now. A claim that
  // is still undecided then is looked at again by the next call.
  bool claim_offer(typename RxRing<kRing>::Taken &t, std::uint64_t &seq) {
    const auto &slot = w_.block->slots[w_.slot];

    for (unsigned tries = 0; tries < kClaims; ++tries) {
      const std::uint64_t o = slot.offer.load(std::memory_order_acquire);

      if (doubt_ != 0) {
        if (o == (doubt_ | kClosing))
          return false; // the publisher is about to decide
        const std::uint64_t d = std::exchange(doubt_, 0);
        if (slot.granted.load(std::memory_order_relaxed) == d) { // it was ours all the time
          if (!accept_offer(d, t, seq))
            return false;
          if (tries != 0 || !may_claim(o))
            return true;
          ring_.give_back(t.id, 0); // from an earlier call, and there is a newer one: skipped
        }
      }

      if (!may_claim(o))
        return false;
      claimed_ = o;
      w_.own->claim.store(o, std::memory_order_seq_cst); // pairs with SlotTx::settle_offer()
      if (slot.offer.load(std::memory_order_seq_cst) == o)
        return accept_offer(o, t, seq);
      doubt_ = o;
    }
    return false;
  }

  // The offer is ours; unless the slot is somebody else's by now, whose claims the publisher looks at instead.
  bool accept_offer(std::uint64_t offer, typename RxRing<kRing>::Taken &t, std::uint64_t &seq) {
    const auto &status = w_.block->slots[w_.slot].status;
    if (status_epoch(status.load(std::memory_order_acquire)) != subscription_.epoch())
      return false;

    seq = offer_seq(offer);
    return ring_.adopt(offer_desc(offer), t);
  }

  ZC_HOT_INLINE bool take_raw(Raw &out) {
    if (state() != SubscriberState::kServing && refresh() != SubscriberState::kServing)
      return false;
    if (leaving_)
      return false;

    typename RxRing<kRing>::Taken t;
    std::uint64_t                 seq = 0;

    if (opts_.delivery == Delivery::kQueue) {
      if (!ring_.take(t))
        return found_nothing();

      // Samples are posted in order, so the gap in the tag places this one.
      seq         = t.desc.tag == kLongGap ? load_once(w_.block->slots[w_.slot].seq[t.id])
                                           : posted_seq_ + 1 + t.desc.tag;
      posted_seq_ = seq;
    } else {
      if (!claim_offer(t, seq))
        return found_nothing();
    }

    const std::uint32_t b = L::buffer_of(t.desc.addr, t.desc.len);
    if (b == kNone || t.desc.flags != virtio::kDescRead) {
      ring_.give_back(t.id, 0);
      ++stats_.bad_descriptors;
      return false;
    }

    std::uint64_t skipped = 0;
    if (seq > last_seq_) {
      skipped   = seq - last_seq_ - 1;
      last_seq_ = seq;
    } else {
      ++stats_.out_of_order;
    }

    ++stats_.received;
    stats_.skipped += skipped;

    out = Raw{t.id, w_.pool->buffers[b].bytes, t.desc.len, skipped};
    return true;
  }

  // Asks the rendezvous now and then whether the publisher's process still runs. When
  // it has ended, refresh() comes here every time, until everything was taken.
  ZC_COLD void look_for_publisher(std::chrono::steady_clock::time_point now) {
    if (w_.publisher_alive == nullptr)
      return;

    if (!publisher_ended_) {
      if (now < next_look_)
        return;
      next_look_ = now + kLookForPublisher;
      if (w_.publisher_alive(w_.context))
        return;
      publisher_ended_ = true;
      look_mask_       = 0;
    }
    subscription_.publisher_ended([this] { return delivered_waiting(); });
  }

  bool found_nothing() {
    if (ring_.broken())
      subscription_.mark_broken();
    else
      refresh();
    return false;
  }

  void release(Sample &s) {
    live_.remove(&s);

    ring_.give_back(s.desc_, s.size_);
    s.detach();

    if (leaving_ && live_.empty())
      subscription_.announce_leave();
  }

  Wiring                w_;
  Options               opts_;
  MisuseLog             misuse_;
  RxRing<kRing>         ring_;
  Subscription<Cfg>     subscription_;
  bool                  leaving_    = false;
  std::uint64_t         last_seq_   = 0; // the slot's count at the last sample handed out
  std::uint64_t         posted_seq_ = 0; // queue: ... at the last one taken from the ring
  IntrusiveList<Sample> live_;
  SubscriberStats       stats_;

  // Latest delivery, see claim_offer().
  static constexpr unsigned kClaims  = 3; // tries for each take()
  std::uint64_t             claimed_ = 0; // the last offer we claimed, taken or not
  std::uint64_t             doubt_   = 0; // ... when the publisher closed it at the same moment

  // Looking for the publisher's process: every 8th refresh() at most, if there is a way
  // to; every time once it has ended. Kept out of the polling path otherwise.
  std::uint32_t refreshed_       = 0;
  std::uint32_t look_mask_       = w_.publisher_alive != nullptr ? 7 : ~std::uint32_t{0};
  bool          publisher_ended_ = false;
  std::chrono::steady_clock::time_point next_look_{};
};

} // namespace zc::direct
