// Rendezvous between processes (Linux). The publisher process runs a
// TopicServer, each subscriber process a TopicClient. They meet on an abstract
// UNIX socket named after the topic and exchange file descriptors only:
//
//   client -> server   Hello    + its own SubscriberBlock, read-only
//   server -> client   Welcome  + PublisherBlock and Pool (read-only),
//                                 the slot's Mailbox (read-write)
//
// The server attaches the client's block to a free slot, identifies the client
// process by a pidfd (taken from the socket itself where the kernel can), and
// resets the slot with a verified ProofOfDeath once that process has exited.
// It never blocks on a client: handshakes are non-blocking and time-limited.
//
// This is v2: it takes the place of include/zc/direct/rendezvous/topic_server.hpp when include_v2/ comes before
// include/ on the include path. The only difference: with a grant for each slot (kGrants, see config/traits.hpp)
// a client that asks for any slot never gets one with a larger grant. It has to ask for that one by number.
#pragma once

#include <poll.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "zc/direct/communication/publisher.hpp"
#include "zc/direct/config/topic_name.hpp"
#include "zc/direct/control/rendezvous.hpp"
#include "zc/direct/posix/memfd.hpp"
#include "zc/direct/posix/unix_socket.hpp"
#include "zc/direct/rendezvous/handshake.hpp"

namespace zc::direct::posix {

// TODO: maybe better names for TopicServer : Rendezvous
template <class Cfg> class TopicServer final : public Rendezvous<Cfg> {
  using L     = Layout<Cfg>;
  using Tr    = Traits<Cfg>;
  using Clock = std::chrono::steady_clock;

public:
  using PublisherT = Publisher<Cfg>;

  static constexpr unsigned kSlots = Tr::kSubscribers;

  struct Options {
    std::uint64_t type_id = 0;

    // Who may subscribe. Default: processes of the server's own user.
    bool (*allow)(const ucred &peer, void *context) = nullptr;
    void *allow_context                             = nullptr;

    unsigned                  poll_every = 64; // pending() makes a syscall every n-th call only
    std::chrono::milliseconds handshake_timeout{1000};
  };

  explicit TopicServer(std::string topic, const Options &o = Options{})
      : topic_(std::move(topic)), opts_(o) {
    if (!is_valid_topic_name(topic_)) {
      error_ = "bad topic name";
      return;
    }

    // TODO: Q: what is the configuration of all shared blocks and sockets and
    // why
    Fd block = create_sealed("zc" + topic_ + "#block", sizeof(typename L::PublisherBlock));
    Fd pool  = create_sealed("zc" + topic_ + "#pool", sizeof(typename L::Pool));

    block_map_ = Mapping::map(block, sizeof(typename L::PublisherBlock), Access::kReadWrite);
    pool_map_  = Mapping::map(pool, sizeof(typename L::Pool), Access::kReadWrite);

    block_ro_ = reopen_read_only(block);
    pool_ro_  = reopen_read_only(pool);

    if (!block_map_ || !pool_map_ || !block_ro_ || !pool_ro_) {
      error_ = "cannot create the shared objects";
      return;
    }

    block_ = L::template construct<typename L::PublisherBlock>(block_map_.get());
    pool_  = L::template construct<typename L::Pool>(pool_map_.get());

    listen_.reset(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));

    sockaddr_un     a;
    const socklen_t len = detail::socket_address(topic_, a);

    if (!listen_ || ::bind(listen_.get(), reinterpret_cast<sockaddr *>(&a), len) != 0 ||
        ::listen(listen_.get(), 16) != 0) {
      error_ = "topic already served, or no socket";
      listen_.reset();
    }
  }

  TopicServer(const TopicServer &)            = delete;
  TopicServer &operator=(const TopicServer &) = delete;

  bool               ok() const { return error_.empty(); }
  const std::string &error() const { return error_; }

  typename PublisherT::Wiring wiring() const { return {block_, pool_}; }

  PublisherT publisher(OnMisuse on_misuse = kDefaultOnMisuse) {
    return PublisherT(wiring(), publisher_options(on_misuse));
  }

  // With `this` as the rendezvous; set it to nullptr and call serve() yourself
  // to keep the publisher's hot path free of any socket polling.
  typename PublisherT::Options publisher_options(OnMisuse on_misuse = kDefaultOnMisuse) {
    return typename PublisherT::Options{topic_, opts_.type_id, on_misuse, this};
  }

  // Rendezvous: the real work happens every poll_every-th collect().
  // TODO: maybe better name options for pending() function
  bool pending() const override {
    // TODO: why countdown_ = 1, what is it for?
    if (--countdown_ != 0)
      return false;

    countdown_ = opts_.poll_every == 0 ? 1 : opts_.poll_every;
    return ok();
  }

  void serve(PublisherT &pub) override {
    if (!ok())
      return;

    watch(pub);
    accept_new();

    for (auto it = waiting_.begin(); it != waiting_.end();) {
      if (welcome(pub, *it) || Clock::now() - it->since > opts_.handshake_timeout)
        it = waiting_.erase(it);
      else
        ++it;
    }
  }

  unsigned clients() const {
    unsigned n = 0;
    for (const Client &c : clients_)
      n += c.active ? 1u : 0u;

    return n;
  }

  int listen_fd() const { return listen_.get(); }

private:
  struct Client {
    Fd      sock;
    Fd      pidfd;
    Mapping sub;
    Mapping mailbox;

    std::uint32_t epoch  = 0;
    bool          active = false;
  };

  struct Waiting {
    Fd                sock;
    Clock::time_point since;
  };

  void accept_new() {
    for (;;) {
      Fd s(::accept4(listen_.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
      if (!s)
        return;

      waiting_.push_back(Waiting{std::move(s), Clock::now()});
    }
  }

  // Ends clients whose incarnation is over, and resets slots whose process
  // exited.
  void watch(PublisherT &pub) {
    for (unsigned c = 0; c < kSlots; ++c) {
      Client &cl = clients_[c];
      if (!cl.active)
        continue;

      if (pub.slot_free(c) || pub.epoch(c) != cl.epoch) {
        cl = Client{}; // left or cut off: hang up
        continue;
      }

      if (auto proof = ProofOfDeath::from_pidfd(cl.pidfd.get(), c, cl.epoch)) {
        pub.reset(*proof);
        cl = Client{};
      }
    }
  }

  // Returns true when the connection is done with (welcomed or refused).
  bool welcome(PublisherT &pub, Waiting &w) {
    detail::Hello   hello{};
    std::vector<Fd> fds;
    const ssize_t   n = detail::recv_with_fds(w.sock.get(), &hello, sizeof hello, fds);

    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
      return false; // nothing yet
    if (n != static_cast<ssize_t>(sizeof hello) || fds.size() != 1 || hello.magic != kMagic ||
        hello.version != kLayoutVersion)
      return refuse(w, Handshake::kProtocol);
    if (hello.fingerprint != L::fingerprint())
      return refuse(w, Handshake::kLayoutMismatch);
    if (opts_.type_id != 0 && hello.type_id != 0 && hello.type_id != opts_.type_id)
      return refuse(w, Handshake::kTypeMismatch);

    ucred     peer{};
    socklen_t len = sizeof peer;

    if (::getsockopt(w.sock.get(), SOL_SOCKET, SO_PEERCRED, &peer, &len) != 0)
      return refuse(w, Handshake::kProtocol);

    const bool allowed =
        opts_.allow != nullptr ? opts_.allow(peer, opts_.allow_context) : peer.uid == ::geteuid();
    if (!allowed)
      return refuse(w, Handshake::kDenied);

    const unsigned slot = pick_slot(pub, hello.slot);
    if (slot >= kSlots)
      return refuse(w, Handshake::kNoSlot);

    Client cl;
    cl.pidfd = detail::peer_pidfd(w.sock.get(), peer.pid);
    cl.sub   = Mapping::map(fds[0], sizeof(typename L::SubscriberBlock), Access::kReadOnly);

    Fd mailbox_fd = create_sealed("zc" + topic_ + "#mailbox" + std::to_string(slot),
                                  sizeof(typename L::Mailbox));
    cl.mailbox    = Mapping::map(mailbox_fd, sizeof(typename L::Mailbox), Access::kReadWrite);

    if (!cl.pidfd || !cl.sub || !cl.mailbox)
      return refuse(w, Handshake::kBadObjects);

    auto       *mailbox = L::template construct<typename L::Mailbox>(cl.mailbox.get());
    const auto *sub     = static_cast<const typename L::SubscriberBlock *>(cl.sub.get());

    cl.epoch = pub.attach(slot, sub, mailbox);
    if (cl.epoch == 0)
      return refuse(w, Handshake::kBadObjects);

    const detail::Welcome ok{kMagic, static_cast<std::uint32_t>(Handshake::kOk), slot, cl.epoch};

    const int out[3] = {block_ro_.get(), pool_ro_.get(), mailbox_fd.get()};
    if (!detail::send_with_fds(w.sock.get(), &ok, sizeof ok, out, 3)) {
      pub.reset(ProofOfDeath::unverified(slot, cl.epoch)); // it never got the objects
      return true;
    }

    cl.sock        = std::move(w.sock);
    cl.active      = true;
    clients_[slot] = std::move(cl);

    return true;
  }

  unsigned pick_slot(const PublisherT &pub, std::uint32_t wanted) const {
    auto usable = [&](unsigned c) { return pub.slot_free(c) && !clients_[c].active; };
    if (wanted != kAnySlot)
      return wanted < kSlots && usable(wanted) ? wanted : kSlots;

    for (unsigned c = 0; c < kSlots; ++c)
      if (Tr::given_to_anyone(c) && usable(c))
        return c;

    return kSlots;
  }

  bool refuse(Waiting &w, Handshake why) {
    const detail::Welcome no{kMagic, static_cast<std::uint32_t>(why), 0, 0};
    detail::send_with_fds(w.sock.get(), &no, sizeof no, nullptr, 0);
    return true;
  }

  std::string topic_;
  Options     opts_;
  std::string error_;

  Mapping block_map_;
  Mapping pool_map_;
  Fd      block_ro_;
  Fd      pool_ro_;

  typename L::PublisherBlock *block_ = nullptr;
  typename L::Pool           *pool_  = nullptr;

  Fd                         listen_;
  std::array<Client, kSlots> clients_{};
  std::vector<Waiting>       waiting_;

  mutable unsigned countdown_ = 1;
};

} // namespace zc::direct::posix
