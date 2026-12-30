// In-process rendezvous: owns the objects of one topic for a publisher thread
// and subscriber threads of the same process.
//
// Every subscriber incarnation gets a freshly constructed SubscriberBlock and
// Mailbox; they are recycled only once the publisher has let go of them and
// the Subscriber object is destroyed. subscribe() may be called from any
// thread; serve() runs in the publisher's thread through Publisher::collect().
//
// This is v2: it takes the place of include/zc/direct/rendezvous/local_domain.hpp when include_v2/ comes before
// include/ on the include path. The only difference: with a grant for each slot (kGrants, see config/traits.hpp)
// subscribe() without a slot never takes one with a larger grant.
#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstring>
#include <mutex>
#include <new>
#include <string>
#include <string_view>

#include "zc/direct/communication/publisher.hpp"
#include "zc/direct/communication/subscriber.hpp"
#include "zc/direct/posix/pages.hpp"

namespace zc::direct {

template <class Cfg> class LocalDomain final : public Rendezvous<Cfg> {
  using L  = Layout<Cfg>;
  using Tr = Traits<Cfg>;

public:
  using PublisherT  = Publisher<Cfg>;
  using SubscriberT = Subscriber<Cfg>;

  static constexpr unsigned kSlots = Tr::kSubscribers;

  explicit LocalDomain(std::string_view topic = {}, std::uint64_t type_id = 0)
      : topic_(topic), type_id_(type_id), block_memory_(sizeof(typename L::PublisherBlock)),
        pool_memory_(sizeof(typename L::Pool)) {
    block_ = L::template construct<typename L::PublisherBlock>(block_memory_.get());
    pool_  = L::template construct<typename L::Pool>(pool_memory_.get());
  }

  // Every Publisher and Subscriber of the domain must be gone by now.
  ~LocalDomain() override {
    for (Registration *r = all_; r != nullptr;) {
      Registration *next = r->next;
      delete r;
      r = next;
    }
  }

  LocalDomain(const LocalDomain &)            = delete;
  LocalDomain &operator=(const LocalDomain &) = delete;

  // The publisher of this domain; its collect() admits new subscribers.
  PublisherT publisher(OnMisuse on_misuse = kDefaultOnMisuse) {
    return PublisherT(typename PublisherT::Wiring{block_, pool_},
                      typename PublisherT::Options{topic_, type_id_, on_misuse, this});
  }

  // A new subscriber incarnation in `slot`. Refused (Refusal::kSlotBusy) while
  // another Subscriber object holds the slot. When Options::type_id is 0 the
  // domain's type is expected.
  SubscriberT subscribe(unsigned slot, typename SubscriberT::Options options = {}) {
    const bool claimed = slot < kSlots && !claimed_[slot].exchange(true, std::memory_order_acq_rel);
    return incarnation(slot, claimed, options);
  }

  // The same in the lowest slot that no Subscriber object holds: slot() of the
  // Subscriber tells which. Refused (Refusal::kSlotBusy, slot() == kSlots) when
  // every slot is held, or only slots with a larger grant are left.
  SubscriberT subscribe(typename SubscriberT::Options options = {}) {
    unsigned slot = 0;
    while (slot < kSlots && (!Tr::given_to_anyone(slot) ||
                             claimed_[slot].exchange(true, std::memory_order_acq_rel)))
      ++slot;
    return incarnation(slot, slot < kSlots, options);
  }

  // ---- Rendezvous: publisher thread ----------------------------------------------

  bool pending() const override {
    return (pending_mask_.load(std::memory_order_acquire) |
            gone_mask_.load(std::memory_order_acquire)) != 0;
  }

  void serve(PublisherT &pub) override {
    // Subscribers whose object is destroyed: in-process that is all a proof
    // of death has to establish, since a destroyed Subscriber (its Samples
    // were emptied) can no longer touch the slot. Close their incarnation,
    // whether or not it ever joined, and free the objects.
    for (Mask m = gone_mask_.exchange(0, std::memory_order_acq_rel); m != 0; m &= m - 1) {
      const unsigned c = static_cast<unsigned>(__builtin_ctz(m));
      Registration  *r = attached_[c];

      if (r == nullptr || !r->subscriber_gone.load(std::memory_order_acquire))
        continue;

      const std::uint32_t epoch = r->epoch.load(std::memory_order_relaxed);
      if (!pub.slot_free(c) && pub.epoch(c) == epoch)
        pub.reset(ProofOfDeath::unverified(c, epoch));

      attached_[c] = nullptr;
      r->publisher_done.store(true, std::memory_order_release);
    }

    for (Mask m = pending_mask_.exchange(0, std::memory_order_acq_rel); m != 0; m &= m - 1) {
      const unsigned c = static_cast<unsigned>(__builtin_ctz(m));
      Registration  *r = pending_[c].load(std::memory_order_acquire);

      if (r == nullptr)
        continue;
      if (!pub.slot_free(c)) { // the previous incarnation has not left yet
        pending_mask_.fetch_or(bit(c), std::memory_order_relaxed);
        continue;
      }
      if (!pending_[c].compare_exchange_strong(r, nullptr, std::memory_order_acq_rel)) {
        pending_mask_.fetch_or(bit(c), std::memory_order_relaxed);
        continue; // replaced meanwhile: try the newer one next time
      }

      if (Registration *prev = std::exchange(attached_[c], nullptr))
        prev->publisher_done.store(true, std::memory_order_release);
      if (r->subscriber_gone.load(std::memory_order_acquire)) {
        r->publisher_done.store(true, std::memory_order_release);
        continue;
      }

      const std::uint32_t epoch = pub.attach(c, r->sub, r->mailbox);
      if (epoch == 0) {
        r->publisher_done.store(true, std::memory_order_release);
        continue;
      }

      attached_[c] = r;
      r->epoch.store(epoch, std::memory_order_release);
    }
  }

  const typename L::PublisherBlock &block() const { return *block_; }

private:
  struct Registration {
    explicit Registration(LocalDomain *d) : domain(d) {}
    ~Registration() { destroy(); }

    void construct() {
      destroy();
      sub_memory     = ::operator new(sizeof(typename L::SubscriberBlock),
                                  std::align_val_t{alignof(typename L::SubscriberBlock)});
      mailbox_memory = ::operator new(sizeof(typename L::Mailbox),
                                      std::align_val_t{alignof(typename L::Mailbox)});
      std::memset(sub_memory, 0, sizeof(typename L::SubscriberBlock));
      std::memset(mailbox_memory, 0, sizeof(typename L::Mailbox));

      sub     = L::template construct<typename L::SubscriberBlock>(sub_memory);
      mailbox = L::template construct<typename L::Mailbox>(mailbox_memory);

      epoch.store(0, std::memory_order_relaxed);
      subscriber_gone.store(false, std::memory_order_relaxed);
      publisher_done.store(false, std::memory_order_relaxed);
    }

    void destroy() {
      if (sub_memory != nullptr) {
        sub->~SubscriberBlock();
        ::operator delete(sub_memory, std::align_val_t{alignof(typename L::SubscriberBlock)});
      }

      if (mailbox_memory != nullptr) {
        mailbox->~Mailbox();
        ::operator delete(mailbox_memory, std::align_val_t{alignof(typename L::Mailbox)});
      }

      sub_memory = mailbox_memory = nullptr;

      sub     = nullptr;
      mailbox = nullptr;
    }

    LocalDomain *domain;
    unsigned     slot = 0;

    void                        *sub_memory     = nullptr;
    void                        *mailbox_memory = nullptr;
    typename L::SubscriberBlock *sub            = nullptr;
    typename L::Mailbox         *mailbox        = nullptr;

    std::atomic<std::uint32_t> epoch{0};               // set by serve() once attached
    std::atomic<bool>          subscriber_gone{false}; // its Subscriber is destroyed
    std::atomic<bool>          publisher_done{false};  // the publisher no longer uses it

    Registration *next = nullptr;
  };

  // A new incarnation in `slot` when the caller claimed it, else a refused one.
  SubscriberT incarnation(unsigned slot, bool claimed, typename SubscriberT::Options options) {
    if (options.type_id == 0)
      options.type_id = type_id_;

    typename SubscriberT::Wiring w;
    w.block = block_;
    w.pool  = pool_;
    w.slot  = slot;

    if (!claimed) {
      w.refusal = Refusal::kSlotBusy;
      return SubscriberT(w, options);
    }

    Registration *r = fresh_registration(slot);

    w.own          = r->sub;
    w.mailbox      = r->mailbox;
    w.epoch_source = &r->epoch;
    w.on_close     = &LocalDomain::closed;
    w.context      = r;

    // An older registration still waiting here was never seen by the
    // publisher (serve() takes it with a compare-exchange): retire it.
    if (Registration *old = pending_[slot].exchange(r, std::memory_order_acq_rel))
      old->publisher_done.store(true, std::memory_order_release);
    pending_mask_.fetch_or(bit(slot), std::memory_order_release);

    return SubscriberT(w, options);
  }

  Registration *fresh_registration(unsigned slot) {
    std::lock_guard<std::mutex> lock(mutex_);
    Registration               *r = all_;

    while (r != nullptr && !(r->subscriber_gone.load(std::memory_order_acquire) &&
                             r->publisher_done.load(std::memory_order_acquire)))
      r = r->next;

    if (r == nullptr) {
      r       = new Registration(this);
      r->next = all_;
      all_    = r;
    }

    r->slot = slot;
    r->construct();
    return r;
  }

  static void closed(void *context) {
    auto        *r = static_cast<Registration *>(context);
    LocalDomain *d = r->domain;

    r->subscriber_gone.store(true, std::memory_order_release);
    d->gone_mask_.fetch_or(bit(r->slot), std::memory_order_acq_rel);
    d->claimed_[r->slot].store(false, std::memory_order_release);
  }

  std::string   topic_;
  std::uint64_t type_id_;

  detail::PageMemory block_memory_;
  detail::PageMemory pool_memory_;

  typename L::PublisherBlock *block_ = nullptr;
  typename L::Pool           *pool_  = nullptr;

  std::array<std::atomic<bool>, kSlots>           claimed_{};
  std::array<std::atomic<Registration *>, kSlots> pending_{};

  std::atomic<Mask> pending_mask_{0};
  std::atomic<Mask> gone_mask_{0};

  std::array<Registration *, kSlots> attached_{}; // publisher thread only

  std::mutex    mutex_; // guards all_ and recycling
  Registration *all_ = nullptr;
};

} // namespace zc::direct
