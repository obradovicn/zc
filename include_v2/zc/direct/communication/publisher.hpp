// The publisher of one direct topic. It owns the pool, decides who gets which
// sample, and keeps every bookkeeping record in its own process memory, where
// no subscriber can reach it.
//
// Threading: all methods, and Loan, belong to one thread (the publisher's).
//
// This is v2: it takes the place of include/zc/direct/communication/publisher.hpp
// when include_v2/ comes before include/ on the include path. It adds a history
// without copies. With
//
//   static constexpr unsigned kKeepLast = 3;
//
// in the configuration, the publisher keeps the last 3 samples it published to
// everyone, in their buffers, and hands those same buffers to a subscriber that
// joins later, oldest first and before any new sample. The pool needs kKeepLast
// buffers more. Without kKeepLast it does what the original does.
//
// Each subscriber can also have a grant of its own: see kGrants in config/traits.hpp. And latest delivery needs
// no mailbox, so attach() takes the subscriber's block only: see SlotTx::settle_offer().
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <type_traits>
#include <utility>

#include "zc/direct/common/misuse.hpp"
#include "zc/direct/communication/buffer_ledger.hpp"
#include "zc/direct/communication/slot_tx.hpp"
#include "zc/direct/communication/wake_protocol.hpp"
#include "zc/direct/config/traits.hpp"
#include "zc/direct/control/membership.hpp"
#include "zc/direct/control/proof_of_death.hpp"
#include "zc/direct/control/rendezvous.hpp"
#include "zc/direct/memory/layout.hpp"
#include "zc/direct/posix/pages.hpp"

namespace zc::direct {

namespace detail {

template <class C, class = void> struct KeepLastOf : std::integral_constant<unsigned, 0> {};
template <class C>
struct KeepLastOf<C, std::void_t<decltype(C::kKeepLast)>>
    : std::integral_constant<unsigned, C::kKeepLast> {};

} // namespace detail

enum class PublishStatus : std::uint8_t {
  kDelivered,   // at least one subscriber got the sample
  kNoReceivers, // nobody addressed was joined with grant left
  kRefused,     // API misuse; the loan stays with the caller
};

struct [[nodiscard]] PublishResult {
  PublishStatus status    = PublishStatus::kRefused;
  unsigned      receivers = 0;

  explicit operator bool() const { return status == PublishStatus::kDelivered; }
};

template <class Cfg> class Publisher {
  using Tr                             = Traits<Cfg>;
  using L                              = Layout<Cfg>;
  static constexpr std::uint16_t kRing = Tr::kRing;

public:
  static constexpr unsigned kKeepLast = detail::KeepLastOf<Cfg>::value;

  static_assert(kKeepLast <= Tr::kSmallestGrant,
                "every subscriber must be able to hold the whole history");
  static_assert(Tr::kPool >= Tr::kIsolationMinimum + kKeepLast || detail::OvercommitOf<Cfg>::value,
                "the history needs buffers of its own: set kPool to at least "
                "the grants of all slots + kWorking + kKeepLast, or kOvercommit = true");

  using Block           = typename L::PublisherBlock;
  using Pool            = typename L::Pool;
  using SubscriberBlock = typename L::SubscriberBlock;

  static constexpr unsigned kSlots    = Tr::kSubscribers;
  static constexpr Mask     kEveryone = kSlots == 32 ? ~Mask{0} : (Mask{1} << kSlots) - 1;

  // The publisher's own objects, constructed with Layout::construct() and
  // mapped writable. Subscriber objects arrive through attach().
  struct Wiring {
    Block *block = nullptr;
    Pool  *pool  = nullptr;
  };

  struct Options {
    std::string_view topic{};
    std::uint64_t    type_id    = 0; // 0: untyped
    OnMisuse         on_misuse  = kDefaultOnMisuse;
    Rendezvous<Cfg> *rendezvous = nullptr;
  };

  // A writable buffer lent to the application. Move-only; a loan that is
  // neither published nor cancelled goes back to the pool when it is destroyed.
  class Loan {
  public:
    Loan() = default;

    Loan(Loan &&o) noexcept
        : owner_(std::exchange(o.owner_, nullptr)), data_(std::exchange(o.data_, nullptr)),
          id_(o.id_), gen_(o.gen_) {}

    Loan &operator=(Loan &&o) noexcept {
      if (this != &o) {
        cancel();
        owner_ = std::exchange(o.owner_, nullptr);
        data_  = std::exchange(o.data_, nullptr);
        id_    = o.id_;
        gen_   = o.gen_;
      }
      return *this;
    }

    Loan(const Loan &)            = delete;
    Loan &operator=(const Loan &) = delete;
    ~Loan() { cancel(); }

    explicit      operator bool() const { return owner_ != nullptr; }
    std::uint8_t *data() const { return data_; }

    static constexpr std::size_t capacity() { return Tr::kBufferSize; }

    // Gives the buffer back unpublished.
    void cancel() {
      if (owner_ != nullptr)
        std::exchange(owner_, nullptr)->return_loan(id_, gen_);
      data_ = nullptr;
    }

  private:
    friend class Publisher;
    Loan(Publisher *owner, std::uint16_t id, std::uint32_t gen, std::uint8_t *data)
        : owner_(owner), data_(data), id_(id), gen_(gen) {}

    Publisher    *owner_ = nullptr;
    std::uint8_t *data_  = nullptr;
    std::uint16_t id_    = 0;
    std::uint32_t gen_   = 0;
  };

  Publisher(const Wiring &w, const Options &o = Options{})
      : block_(w.block), pool_(w.pool), rendezvous_(o.rendezvous), misuse_(o.on_misuse),
        membership_(w.block) {
    ok_ = block_ != nullptr && pool_ != nullptr && L::check(*block_) && L::check(*pool_);
    if (!ok_)
      return;

    auto &h = block_->header;
    h.state.store(static_cast<std::uint32_t>(BlockState::kInitialising), std::memory_order_relaxed);

    h.integrity = static_cast<std::uint32_t>(Tr::kIntegrity);
    h.type_id   = o.type_id;

    const std::size_t n = std::min(o.topic.size(), kTopicCapacity - 1);
    std::memcpy(h.topic, o.topic.data(), n);
    h.topic[n] = '\0';

    // TODO: Q: why load and store instad of add with 1 line
    incarnation_ = h.incarnation.load(std::memory_order_relaxed) + 1;
    h.incarnation.store(incarnation_, std::memory_order_relaxed);

    // TODO: Explain state diagrams of slots, subs, pubs, etc...
    membership_.restart();
    ledger_.fill();

    h.state.store(static_cast<std::uint32_t>(BlockState::kReady), std::memory_order_release);
  }

  // Subscribers see kPublisherGone once they have taken what was delivered to
  // them: the header first, then every slot's status word, which is all a serving
  // subscriber checks. Subscribers asleep in wait_for() are woken to notice.
  // Destroy the publisher before the rendezvous whose objects it uses.
  ~Publisher() {
    if (!ok_)
      return;

    block_->header.state.store(static_cast<std::uint32_t>(BlockState::kClosed),
                               std::memory_order_relaxed);

    membership_.stop_all();
    wake(membership_.serving());
  }

  Publisher(const Publisher &)            = delete;
  Publisher &operator=(const Publisher &) = delete;

  bool ok() const { return ok_; }

  // ---- data path
  // -----------------------------------------------------------------

  // A writable buffer, or an empty loan when kWorking loans are already out
  // (API misuse) or the pool is empty (impossible unless overcommitted).
  [[nodiscard]] Loan loan() {
    if (!ok_)
      return Loan{};

    tend(Tr::kReapBatch);

    if (ledger_.working_full()) {
      misuse_.report(Misuse::kWorkingExceeded);
      return Loan{};
    }

    std::uint16_t id         = kNone;
    std::uint32_t generation = 0;
    if (!ledger_.lend(id, generation)) { // only an overcommitted pool runs dry
      // TODO: why collect() if we already called tend before in this func
      collect();
      if (!ledger_.lend(id, generation))
        return Loan{};
    }

    if constexpr (Tr::kSealPublished)
      detail::protect(buffer(id), Tr::kBufferSize, true);

    return Loan(this, id, generation, buffer(id));
  }

  // Hands `size` bytes of the loan to every joined subscriber in `to` that has
  // grant left. Consumes the loan, unless the call is refused.
  //
  // The sample gets the next number, see last_seq(). To send a sample once more, for
  // example to a subscriber that joined late, give the number it had as `seq`.
  PublishResult publish(Loan &&loan, std::uint32_t size, Mask to = kEveryone,
                        std::uint64_t seq = 0) {
    if (!loan)
      return refuse(Misuse::kNotALoan);
    if (loan.owner_ != this || !ledger_.is_lent(loan.id_, loan.gen_))
      return refuse(Misuse::kForeignLoan);
    if (size == 0 || size > Tr::kBufferSize)
      return refuse(Misuse::kInvalidSize);

    const std::uint16_t id = loan.id_;

    loan.owner_ = nullptr;
    loan.data_  = nullptr;
    ledger_.unloan(id);
    block_->seq[id] = seq != 0 ? seq : ++last_seq_;
    if constexpr (Tr::kSealPublished)
      detail::protect(buffer(id), Tr::kBufferSize, false);

    Mask     holders   = 0;
    Mask     settled   = 0;
    unsigned receivers = 0;
    for (Mask m = membership_.serving() & to; m != 0; m &= m - 1) {
      const unsigned c = lowest(m);

      switch (tx_[c].deliver(ledger_, id, size)) {
      case SlotTx<Cfg>::Outcome::kDelivered:
        holders |= bit(c);
        ++receivers;
        break;
      case SlotTx<Cfg>::Outcome::kFaulted:
        fault(c);
        break;
      case SlotTx<Cfg>::Outcome::kSettled:
        settled |= bit(c);
        break;
      case SlotTx<Cfg>::Outcome::kSkipped:
        break;
      }
    }

    // Only what everyone was meant to get: a later subscriber must not see a
    // sample that was addressed to others.
    if (kKeepLast != 0 && (to & kEveryone) == kEveryone) {
      size_[id] = size;
      ledger_.hold_and_keep(id, holders, kKeepLast);
    } else {
      ledger_.hold(id, holders);
    }
    wake(holders | settled);
    if (holders == 0)
      return PublishResult{PublishStatus::kNoReceivers, 0};

    return PublishResult{PublishStatus::kDelivered, receivers};
  }

  // Takes back everything subscribers returned, admits joins, notices
  // leaves. loan() does the same, but takes a slot's returns back only in
  // batches of Traits::kReapBatch (the pool never needs them sooner: see
  // Traits::kIsolationMinimum). Call it to bring stats(), held() and
  // free_buffers() up to date, and now and then when publishing rarely, so
  // that joins and leaves are served.
  void collect() {
    if (ok_)
      tend(1);
  }

  // ---- membership
  // ------------------------------------------------------------------

  // Attaches a new subscriber incarnation to a free slot: its own block
  // (read-only for us), freshly constructed. Returns the epoch the subscriber
  // must quote to join, or 0 when the slot is taken or the block is not what
  // it should be.
  std::uint32_t attach(unsigned slot, const SubscriberBlock *sub) {
    if (!ok_ || slot >= kSlots || sub == nullptr || !slot_free(slot) || !L::check(*sub))
      return 0;

    tx_[slot].bind(slot, block_->slots[slot], sub);
    return membership_.open(slot, sub);
  }

  // Closes a slot whose subscriber incarnation is proven gone, and takes back
  // what it held. A proof for an older incarnation is ignored.
  bool reset(const ProofOfDeath &proof) {
    const unsigned c = proof.slot();
    if (!ok_ || c >= kSlots || slot_free(c) || membership_.epoch(c) != proof.epoch())
      return false;

    close(c, SlotPhase::kClosed);
    return true;
  }

  bool slot_free(unsigned slot) const { return membership_.slot_free(slot); }

  SlotPhase        phase(unsigned slot) const { return membership_.phase(slot); }
  std::uint32_t    epoch(unsigned slot) const { return membership_.epoch(slot); }
  Delivery         delivery(unsigned slot) const { return tx_[slot].delivery(); }
  unsigned         held(unsigned slot) const { return tx_[slot].held(); } // see collect()
  const SlotStats &stats(unsigned slot) const { return tx_[slot].stats(); }

  Mask serving() const { return membership_.serving(); }

  // The number of the newest sample: what Sample::seq() returns to every subscriber.
  // The first is 1; samples that nobody received count too. 0: nothing published yet.
  std::uint64_t last_seq() const { return last_seq_; }

  std::size_t      free_buffers() const { return ledger_.free_count(); }
  std::size_t      kept_buffers() const { return ledger_.kept_count(); }
  unsigned         loans_out() const { return ledger_.loans_out(); }
  const MisuseLog &misuse() const { return misuse_; }
  std::uint32_t    incarnation() const { return incarnation_; }

  // Buffer conservation and grant accounting; cheap enough for tests.
  bool check_invariants() const {
    std::array<unsigned, kSlots> per{};

    if (!ledger_.audit(per))
      return false;

    for (unsigned c = 0; c < kSlots; ++c) {
      const auto &tx = tx_[c];
      if (per[c] != tx.held() || tx.held() > Tr::grant(c))
        return false;
      if (!slot_free(c) && tx.in_flight() != tx.held())
        return false;
    }

    return true;
  }

private:
  static constexpr unsigned lowest(Mask m) { return static_cast<unsigned>(__builtin_ctz(m)); }

  std::uint8_t *buffer(std::uint16_t id) { return pool_->buffers[id].bytes; }

  PublishResult refuse(Misuse m) {
    misuse_.report(m);
    return PublishResult{PublishStatus::kRefused, 0};
  }

  void return_loan(std::uint16_t id, std::uint32_t gen) { ledger_.return_loan(id, gen); }

  // Serves the rendezvous, takes back the returns of every slot holding
  // at least `batch` descriptors (or its whole grant), closes slots whose subscriber left and
  // admits those that joined.
  void tend(unsigned batch) {
    if (rendezvous_ != nullptr && rendezvous_->pending())
      rendezvous_->serve(*this);

    for (Mask m = membership_.serving(); m != 0; m &= m - 1) {
      const unsigned c = lowest(m);

      if (tx_[c].held() >= std::min(batch, Tr::reap_batch(c)) && !tx_[c].collect_returns(ledger_)) {
        fault(c);
        continue;
      }
      if (membership_.left(c))
        close(c, SlotPhase::kClosed);
    }

    for (Mask m = membership_.joining(); m != 0; m &= m - 1)
      admit(lowest(m));
  }

  ZC_COLD void admit(unsigned c) {
    Delivery delivery = Delivery::kQueue;

    switch (membership_.admit(c, delivery)) {
    case Membership<Cfg>::Admission::kAdmitted:
      tx_[c].set_delivery(delivery);
      if constexpr (kKeepLast != 0)
        give_history(c);
      break;
    case Membership<Cfg>::Admission::kBadDelivery:
      fault(c);
      break;
    case Membership<Cfg>::Admission::kPending:
      break;
    }
  }

  // Hands the kept buffers to the subscriber just admitted, oldest first; only
  // the newest for latest delivery. Admission happens in loan() and collect(),
  // never in publish(), so no new sample can come before them.
  ZC_COLD void give_history(unsigned c) {
    std::uint16_t id = tx_[c].delivery() == Delivery::kLatest ? ledger_.newest_kept()
                                                              : ledger_.oldest_kept();
    for (; id != kNone; id = ledger_.kept_after(id)) {
      // It holds nothing yet and kKeepLast <= its grant, so there is room.
      if (tx_[c].deliver(ledger_, id, size_[id]) != SlotTx<Cfg>::Outcome::kDelivered)
        return fault(c);
      ledger_.add_holder(id, c);
    }
    wake(bit(c));
  }

  // Ends an incarnation and takes back everything it held. Safe for everybody
  // but that incarnation: it left, broke the protocol, or is proven gone.
  ZC_COLD void close(unsigned c, SlotPhase phase) {
    tx_[c].release(ledger_);
    membership_.close(c, phase);
  }

  ZC_COLD void fault(unsigned c) {
    tx_[c].record_fault();
    close(c, SlotPhase::kFaulted);
  }

  // Wakes subscribers that announced they may sleep (see WakeProtocol).
  void wake(Mask delivered) {
    WakeProtocol<Cfg>::wake(*block_, delivered, membership_.wakeups(),
                            [this](unsigned c) { return membership_.sleeping(c); });
  }

  Block           *block_;
  Pool            *pool_;
  Rendezvous<Cfg> *rendezvous_;
  MisuseLog        misuse_;

  bool          ok_          = false;
  std::uint32_t incarnation_ = 0;
  std::uint64_t last_seq_    = 0;

  Membership<Cfg>                       membership_;
  std::array<SlotTx<Cfg>, kSlots>       tx_{};
  BufferLedger<Tr::kPool, Tr::kWorking> ledger_;

  // The size of each kept sample.
  std::array<std::uint32_t, kKeepLast != 0 ? Tr::kPool : 1> size_{};
};

} // namespace zc::direct
