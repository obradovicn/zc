// zc::idl: what the code zidl generates is built from. A Writer publishes one channel of a deployment, a
// Reader subscribes to one. Both use zc::direct as any application does (a TopicServer with its Publisher, a
// TopicClient with its Subscriber) and add what the deployment states: which uid joins which slot, the
// history a late subscriber gets, the CRC after a sample, and for each subscriber how it takes a sample (in
// place, or as a snapshot of the whole sample or of the fields it reads) and what it checks first.
//
// Threading: a Writer or a Reader, and what it hands out, belong to one thread.
#pragma once

#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "zc/direct/communication/publisher.hpp"
#include "zc/direct/communication/subscriber.hpp"
#include "zc/direct/rendezvous/topic_client.hpp"
#include "zc/direct/rendezvous/topic_server.hpp"
#include "zc/idl/columns.hpp"
#include "zc/idl/crc32c.hpp"
#include "zc/idl/plain.hpp"

namespace zc::idl {

// CLOCK_MONOTONIC in nanoseconds: the clock max_age compares with, unless Options says otherwise.
inline std::uint64_t monotonic_ns() {
  timespec t{};
  ::clock_gettime(CLOCK_MONOTONIC, &t);
  return static_cast<std::uint64_t>(t.tv_sec) * 1'000'000'000u +
         static_cast<std::uint64_t>(t.tv_nsec);
}

struct Options {
  // Put before every topic name, e.g. "/test42": runs of one deployment side by side.
  std::string topic_prefix{};

  // Also admit processes of this user, to any slot, whatever the slot table says: for tests.
  bool same_user = false;

  // How long a Reader waits for its publisher when it connects.
  std::chrono::milliseconds timeout{2000};

  // Now, on the clock of the models' time fields: what max_age compares with.
  std::uint64_t (*clock)() = monotonic_ns;

  zc::direct::OnMisuse on_misuse = zc::direct::kDefaultOnMisuse;
};

// Which uid may join a channel, and in which slot.
struct SlotByUid {
  unsigned uid;
  unsigned slot;
};

// How a Reader takes a sample.
enum class Take : std::uint8_t {
  kInPlace,         // reads the publisher's buffer
  kSnapshot,        // copies the whole sample into private memory, then checks the copy
  kPartialSnapshot, // copies the header and the columns it reads, then checks the copy
};

// A column, or the keys or the values of a map, that a partial snapshot copies.
struct Region {
  std::uint32_t count_at; // where its count is in the header
  std::uint32_t offset;   // where it starts
  std::uint32_t capacity; // elements, at most
  std::uint32_t bits;     // per element
};

// What a Reader decides about a sample before the application sees it.
enum class Verdict : std::uint8_t {
  kOk,
  kMalformed, // the wrong size, a count above its capacity, a bool that is not 0 or 1, unsorted keys
  kCrc,       // the CRC after the sample does not match it
  kAge,       // its time field is more than max_age before now, or after now
  kRange,     // a value it reads is outside the model's range
};

// The samples a Reader gave back unseen, by Verdict.
struct Rejected {
  std::uint64_t malformed = 0;
  std::uint64_t crc       = 0;
  std::uint64_t age       = 0;
  std::uint64_t range     = 0;
};

namespace detail {

inline std::byte *bytes(std::uint8_t *p) {
  return reinterpret_cast<std::byte *>(p);
}
inline const std::byte *bytes(const std::uint8_t *p) {
  return reinterpret_cast<const std::byte *>(p);
}

// In plain C a view is the model's struct, reached through a pointer; a view zidl generates for a
// representation of its own is a class over the sample's bytes.
template <class View, bool = IsAccessor<View>::value> struct WriteHandle {
  using Type = View *;
  static Type  make(std::byte *p) { return ::new (static_cast<void *>(p)) View; } // not cleared
  static View *get(const Type &h) { return h; }
};
template <class View> struct WriteHandle<View, true> {
  using Type = View;
  static Type  make(std::byte *p) { return View(p); }
  static View *get(Type &h) { return &h; }
};

template <class View, bool = IsAccessor<View>::value> struct ReadHandle {
  using Type = const View *;
  static Type make(const std::byte *p) { return std::launder(reinterpret_cast<const View *>(p)); }
  static const View *get(const Type &h) { return h; }
};
template <class View> struct ReadHandle<View, true> {
  using Type = View;
  static Type        make(const std::byte *p) { return View(p); }
  static const View *get(const Type &h) { return &h; }
};

struct AlignedDelete {
  void operator()(std::byte *p) const { ::operator delete(p, std::align_val_t{kCacheLine}); }
};
using Buffers = std::unique_ptr<std::byte, AlignedDelete>;

inline Buffers allocate(std::size_t size) {
  auto *p = static_cast<std::byte *>(::operator new(size, std::align_val_t{kCacheLine}));
  std::memset(p, 0, size);
  return Buffers(p);
}

} // namespace detail

// Publishes one channel: a TopicServer and its Publisher, the slot table, history and CRC. Serves joins
// while you loan (every 10 ms at most) and whenever you call collect().
template <class Channel, class View> class Writer {
  using Server = zc::direct::posix::TopicServer<Channel>;
  using Pub    = zc::direct::Publisher<Channel>;
  using H      = detail::WriteHandle<View>;

  static constexpr std::uint32_t kSize =
      static_cast<std::uint32_t>(Channel::kSampleBytes + (Channel::kCrc ? 4 : 0));
  static_assert(kSize <= Channel::kBufferSize, "the sample and its CRC must fit in a buffer");
  static_assert(IsAccessor<View>::value || sizeof(View) == Channel::kSampleBytes,
                "a plain C channel carries its model's struct");

public:
  static constexpr auto kServeEvery = std::chrono::milliseconds(10);

  // A sample under construction in a buffer of the pool. loan() does not clear it: write every field.
  class Loan {
  public:
    Loan() = default;

    explicit operator bool() const { return static_cast<bool>(raw_); }
    View    *operator->() { return H::get(view_); }
    View    &operator*() { return *H::get(view_); }

    void cancel() { raw_.cancel(); }

  private:
    friend class Writer;
    explicit Loan(typename Pub::Loan raw)
        : raw_(std::move(raw)), view_(H::make(detail::bytes(raw_.data()))) {}

    typename Pub::Loan raw_;
    typename H::Type   view_{};
  };

  explicit Writer(const Options &o = Options{})
      : topic_(o.topic_prefix + std::string(Channel::kName)), same_user_(o.same_user),
        server_(topic_, server_options(this)),
        pub_(server_.wiring(),
             typename Pub::Options{topic_, Channel::kTypeId, o.on_misuse, nullptr}) {
    if constexpr (Channel::kHistory > 0)
      history_ = detail::allocate(std::size_t{Channel::kHistory} * kSize);
  }

  Writer(const Writer &)            = delete;
  Writer &operator=(const Writer &) = delete;

  bool        ok() const { return server_.ok() && pub_.ok(); }
  bool        connected() const { return true; }
  std::string error() const {
    if (!server_.ok())
      return server_.error();
    return pub_.ok() ? std::string() : std::string("the publisher cannot use the shared objects");
  }

  // A buffer to write, or an empty Loan: when the Writer is not ok(), or `working` loans are out.
  [[nodiscard]] Loan loan() {
    if (!ok())
      return Loan{};
    serve(false);

    auto raw = pub_.loan();
    if (!raw)
      return Loan{};
    return Loan(std::move(raw));
  }

  // Adds the CRC, gives subscribers that joined since the last call the history, keeps the sample in
  // it, and publishes the sample to every subscriber.
  zc::direct::PublishResult publish(Loan &&loan) {
    if (loan) {
      std::byte *data = detail::bytes(loan.raw_.data());
      if constexpr (Channel::kCrc)
        store(data + Channel::kSampleBytes, crc32c(data, Channel::kSampleBytes));
      if constexpr (Channel::kHistory > 0) {
        give_history();
        keep(data);
      }
    }
    return pub_.publish(std::move(loan.raw_), kSize);
  }

  // Serves joins and leaves now, takes back what subscribers returned, and gives subscribers that
  // joined the history. Call it now and then when you publish rarely.
  void collect() {
    if (!ok())
      return;
    serve(true);
    pub_.collect();
    if constexpr (Channel::kHistory > 0)
      give_history();
  }

  Pub    &publisher() { return pub_; }
  Server &server() { return server_; }

private:
  static typename Server::Options server_options(Writer *self) {
    typename Server::Options o;
    o.type_id       = Channel::kTypeId;
    o.allow         = &Writer::allow;
    o.allow_context = self;
    return o;
  }

  // The slot table admits uids; which slot each one asks for is up to the generated Reader.
  static bool allow(const ucred &peer, void *context) {
    const auto *self = static_cast<const Writer *>(context);
    if (self->same_user_ && peer.uid == ::geteuid())
      return true;
    for (const SlotByUid &s : Channel::kSlotTable)
      if (s.uid == peer.uid)
        return true;
    return false;
  }

  void serve(bool now) {
    const auto t = std::chrono::steady_clock::now();
    if (!now && t - served_ < kServeEvery)
      return;
    served_ = t;
    server_.serve(pub_);
  }

  void keep(const std::byte *data) {
    std::memcpy(history_.get() + std::size_t{next_} * kSize, data, kSize);
    numbers_[next_] = pub_.last_seq() + 1; // publish() follows at once
    next_           = (next_ + 1) % Channel::kHistory;
    if (kept_ < Channel::kHistory)
      ++kept_;
  }

  // Republishes the samples kept, oldest first, to the slots whose subscriber is new: a slot's epoch
  // changes with every subscriber that joins it. A loan can admit a subscriber that joined meanwhile, so
  // the rounds go on until none is new: no subscriber gets a sample before the history.
  void give_history() {
    for (;;) {
      Mask fresh = 0;
      for (Mask m = pub_.serving(); m != 0; m &= m - 1) {
        const auto s = static_cast<unsigned>(__builtin_ctz(m));
        if (given_[s] != pub_.epoch(s)) {
          given_[s] = pub_.epoch(s);
          fresh |= bit(s);
        }
      }
      if (fresh == 0 || kept_ == 0)
        return;
      for (unsigned i = 0; i < kept_; ++i) {
        const unsigned at  = (next_ + Channel::kHistory - kept_ + i) % Channel::kHistory;
        auto           raw = pub_.loan(); // kWorking has one loan more for this
        if (!raw)
          return; // only an overcommitted pool runs dry
        std::memcpy(raw.data(), history_.get() + std::size_t{at} * kSize, kSize);
        (void)pub_.publish(std::move(raw), kSize, fresh, numbers_[at]);
      }
    }
  }

  std::string topic_;
  bool        same_user_;
  Server      server_;
  Pub         pub_;

  std::chrono::steady_clock::time_point served_{};

  detail::Buffers                        history_;
  unsigned                               kept_ = 0, next_ = 0;
  std::array<std::uint32_t, Pub::kSlots> given_{}; // per slot: the epoch that got the history

  std::array<std::uint64_t, Channel::kHistory + 1> numbers_{}; // of the samples in the history
};

// Subscribes to one channel as Setup states: slot, delivery, wakeups, how it takes a sample, and the
// checks a sample passes before the application sees it. Connects when constructed.
template <class Setup, class View> class Reader {
  using Channel = typename Setup::Channel;
  using Client  = zc::direct::posix::TopicClient<Channel>;
  using Sub     = zc::direct::Subscriber<Channel>;
  using H       = detail::ReadHandle<View>;

  static constexpr std::size_t kSize   = Channel::kSampleBytes + (Channel::kCrc ? 4 : 0);
  static constexpr bool        kCopies = Setup::kTake != Take::kInPlace;
  static_assert(IsAccessor<View>::value || sizeof(View) == Channel::kSampleBytes,
                "a plain C channel carries its model's struct");
  static_assert(Setup::kHold >= 1);

public:
  // A sample to read: in the publisher's buffer, or in a private copy. Move-only; gives the sample
  // back when destroyed, which must happen before its Reader is destroyed. Empty when there was none.
  class Taken {
  public:
    Taken() = default;
    Taken(Taken &&o) noexcept { take_over(o); }
    Taken &operator=(Taken &&o) noexcept {
      if (this != &o) {
        release();
        take_over(o);
      }
      return *this;
    }
    Taken(const Taken &)            = delete;
    Taken &operator=(const Taken &) = delete;
    ~Taken() { release(); }

    explicit    operator bool() const { return owner_ != nullptr; }
    const View *operator->() const { return H::get(view_); }
    const View &operator*() const { return *H::get(view_); }

    // The writer's number of the sample, the same for every reader; a sample from the
    // history keeps the number it had.
    std::uint64_t seq() const { return sample_ ? sample_->seq() : seq_; }
    std::uint64_t skipped() const { return skipped_; } // samples missed before it

    void release() {
      if (owner_ != nullptr)
        std::exchange(owner_, nullptr)->give_back(buffer_);
      sample_.reset();
    }

  private:
    friend class Reader;

    void take_over(Taken &o) {
      owner_   = std::exchange(o.owner_, nullptr);
      sample_  = std::move(o.sample_);
      buffer_  = o.buffer_;
      view_    = o.view_;
      seq_     = o.seq_;
      skipped_ = o.skipped_;
      o.sample_.reset();
    }

    Reader                             *owner_ = nullptr;
    std::optional<typename Sub::Sample> sample_;     // in place
    unsigned                            buffer_ = 0; // a copy: which of the Reader's buffers
    typename H::Type                    view_{};
    std::uint64_t                       seq_     = 0; // of a copy
    std::uint64_t                       skipped_ = 0;
  };

  explicit Reader(const Options &o = Options{})
      : topic_(o.topic_prefix + std::string(Channel::kName)), options_(o) {
    if constexpr (kCopies)
      copies_ = detail::allocate(std::size_t{Setup::kHold} * Channel::kBufferSize);
    connect();
  }

  Reader(const Reader &)            = delete;
  Reader &operator=(const Reader &) = delete;

  // Connects again: when the publisher was not there in time, or has restarted. Not while a sample
  // is held.
  bool connect() {
    if (held_ > 0)
      return false;
    client_.reset();

    typename Client::Options o;
    o.subscriber.delivery            = Setup::kDelivery;
    o.subscriber.wakeups             = Setup::kWakeups;
    o.subscriber.type_id             = Channel::kTypeId;
    o.subscriber.zero_copy_integrity = Setup::kZeroCopyIntegrity;
    o.subscriber.on_misuse           = options_.on_misuse;
    o.slot                           = Setup::kSlot;
    o.timeout                        = options_.timeout;
    client_.emplace(topic_, o);
    return ok();
  }

  bool                         ok() const { return client_.has_value() && client_->ok(); }
  bool                         connected() const { return true; }
  zc::direct::posix::Handshake status() const {
    return client_ ? client_->status() : zc::direct::posix::Handshake::kNoServer;
  }
  std::string error() const { return ok() ? std::string() : to_string(status()); }

  // The next sample (queue) or the newest (latest) that passes the checks; empty when there is none,
  // or while `hold` samples are held.
  Taken take() {
    if (!ok() || held_ >= Setup::kHold)
      return Taken{};
    for (;;) {
      Taken            t;
      const std::byte *data = nullptr;
      std::size_t      size = 0;

      if constexpr (Setup::kTake == Take::kSnapshot) {
        t.buffer_       = free_copy();
        std::byte *copy = copies_.get() + std::size_t{t.buffer_} * Channel::kBufferSize;
        const auto info = client_->subscriber().take_copy(copy, Channel::kBufferSize);
        if (!info)
          return Taken{};
        data       = copy;
        size       = info->size;
        t.seq_     = info->seq;
        t.skipped_ = info->skipped;
      } else {
        auto s = client_->subscriber().take();
        if (!s)
          return Taken{};
        size       = s->size();
        t.skipped_ = s->skipped();
        if constexpr (Setup::kTake == Take::kPartialSnapshot) {
          t.seq_          = s->seq();
          t.buffer_       = free_copy();
          std::byte *copy = copies_.get() + std::size_t{t.buffer_} * Channel::kBufferSize;
          if (size == kSize)
            copy_read(copy, detail::bytes(s->data()));
          data = copy; // s gives the buffer back here, before the checks
        } else {
          data = detail::bytes(s->data());
          t.sample_.emplace(std::move(*s));
        }
      }

      const Verdict v = judge(data, size);
      if (v != Verdict::kOk) {
        count(v);
        continue;
      }
      t.owner_ = this;
      t.view_  = H::make(data);
      ++held_;
      if constexpr (kCopies)
        busy_[t.buffer_] = true;
      return t;
    }
  }

  // take(), waiting at most `timeout` for a sample that passes the checks.
  Taken wait_for(std::chrono::nanoseconds timeout) {
    const auto until = std::chrono::steady_clock::now() + timeout;
    for (;;) {
      if (Taken t = take())
        return t;
      if (!ok() || held_ >= Setup::kHold)
        return Taken{};
      const auto left = until - std::chrono::steady_clock::now();
      if (left <= std::chrono::nanoseconds::zero() || !client_->subscriber().wait_for(left))
        return Taken{};
    }
  }

  const Rejected &rejected() const { return rejected_; }

  Sub &subscriber() { return client_->subscriber(); } // when ok()

private:
  unsigned free_copy() const {
    unsigned i = 0;
    while (busy_[i])
      ++i;
    return i;
  }

  void give_back(unsigned buffer) {
    --held_;
    if constexpr (kCopies)
      busy_[buffer] = false;
  }

  // The header, then of each column read as many elements as the copied header counts, at most its
  // capacity: what the copy holds is what its counts say, whatever the publisher does meanwhile.
  static void copy_read(std::byte *to, const std::byte *from) {
    std::memcpy(to, from, Setup::kHeaderBytes);
    for (const Region &r : Setup::kRegions) {
      std::uint32_t n = load<std::uint32_t>(to + r.count_at);
      if (n > r.capacity)
        n = r.capacity;
      std::memcpy(to + r.offset, from + r.offset, (std::size_t{n} * r.bits + 7) / 8);
    }
  }

  Verdict judge(const std::byte *data, std::size_t size) const {
    if (size != kSize)
      return Verdict::kMalformed;
    if constexpr (Setup::kCheckCrc)
      if (load<std::uint32_t>(data + Channel::kSampleBytes) != crc32c(data, Channel::kSampleBytes))
        return Verdict::kCrc;
    return Setup::check(data, Setup::kMaxAgeNs != 0 ? options_.clock() : 0);
  }

  void count(Verdict v) {
    switch (v) {
    case Verdict::kMalformed:
      ++rejected_.malformed;
      break;
    case Verdict::kCrc:
      ++rejected_.crc;
      break;
    case Verdict::kAge:
      ++rejected_.age;
      break;
    case Verdict::kRange:
      ++rejected_.range;
      break;
    case Verdict::kOk:
      break;
    }
  }

  std::string           topic_;
  Options               options_;
  std::optional<Client> client_;

  detail::Buffers                copies_; // kHold buffers, for snapshots
  std::array<bool, Setup::kHold> busy_{};
  unsigned                       held_ = 0;
  Rejected                       rejected_;
};

// An end that the deployment leaves unconnected: its channel is not declared there, or travels on a
// transport that zidl does not generate code for yet (SOME/IP, gRPC, UDP). It compiles as a Writer or
// a Reader does, so that one app builds for every deployment, and nothing reaches it.
template <class View> class UnconnectedWriter {
public:
  class Loan {
  public:
    explicit operator bool() const { return false; }
    View    *operator->() { return nullptr; }
    View    &operator*() { return *operator->(); }
    void     cancel() {}
  };

  explicit UnconnectedWriter(const Options & = Options{}) {}

  bool        ok() const { return true; }
  bool        connected() const { return false; }
  std::string error() const { return {}; }

  [[nodiscard]] Loan        loan() { return Loan{}; }
  zc::direct::PublishResult publish(Loan &&) {
    return {zc::direct::PublishStatus::kNoReceivers, 0};
  }
  void collect() {}
};

template <class View> class UnconnectedReader {
public:
  class Taken {
  public:
    explicit      operator bool() const { return false; }
    const View   *operator->() const { return nullptr; }
    const View   &operator*() const { return *operator->(); }
    std::uint64_t seq() const { return 0; }
    std::uint64_t skipped() const { return 0; }
    void          release() {}
  };

  explicit UnconnectedReader(const Options & = Options{}) {}

  bool        ok() const { return true; }
  bool        connected() const { return false; }
  std::string error() const { return {}; }

  Taken take() { return Taken{}; }
  Taken wait_for(std::chrono::nanoseconds timeout) {
    std::this_thread::sleep_for(timeout); // nothing comes in time
    return Taken{};
  }
  const Rejected &rejected() const { return rejected_; }

private:
  Rejected rejected_;
};

} // namespace zc::idl
