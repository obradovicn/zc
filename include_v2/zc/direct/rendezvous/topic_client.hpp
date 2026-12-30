// The subscriber process's side of the rendezvous between processes (Linux): creates its own sealed
// SubscriberBlock, connects to the topic's abstract UNIX socket, sends Hello with the block (read-only), and
// maps what the server's Welcome brings: the publisher's block and pool (read-only). See
// rendezvous/topic_server.hpp for the other side.
//
// This is v2: it takes the place of include/zc/direct/rendezvous/topic_client.hpp when include_v2/ comes before
// include/ on the include path. The only difference: there is no Mailbox (memory/layout.hpp). The block that
// this process brings itself is the only shared memory it can write.
#pragma once

#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "zc/direct/communication/subscriber.hpp"
#include "zc/direct/config/topic_name.hpp"
#include "zc/direct/memory/layout.hpp"
#include "zc/direct/posix/memfd.hpp"
#include "zc/direct/posix/unix_socket.hpp"
#include "zc/direct/rendezvous/handshake.hpp"

namespace zc::direct::posix {

template <class Cfg> class TopicClient {
  using L = Layout<Cfg>;

public:
  using SubscriberT = Subscriber<Cfg>;

  struct Options {
    typename SubscriberT::Options subscriber{};
    std::uint32_t                 slot = kAnySlot;
    std::chrono::milliseconds     timeout{2000};
  };

  explicit TopicClient(std::string topic, const Options &o = Options{}) : topic_(std::move(topic)) {
    status_ = connect(o);
  }

  TopicClient(const TopicClient &)            = delete;
  TopicClient &operator=(const TopicClient &) = delete;

  bool         ok() const { return status_ == Handshake::kOk; }
  Handshake    status() const { return status_; }
  SubscriberT &subscriber() { return *sub_; }
  unsigned     slot() const { return slot_; }

  // The publisher's block, read-only (diagnostics).
  const typename L::PublisherBlock *block() const {
    return static_cast<const typename L::PublisherBlock *>(block_.get());
  }

  // False once the publisher process closed the connection (it exited, or it
  // ended this incarnation).
  bool publisher_alive() const {
    if (!sock_)
      return false;

    pollfd p{sock_.get(), POLLIN, 0};
    if (::poll(&p, 1, 0) != 1)
      return true;

    char byte;
    return ::recv(sock_.get(), &byte, 1, MSG_PEEK | MSG_DONTWAIT) != 0 &&
           (p.revents & (POLLHUP | POLLERR)) == 0;
  }

private:
  Handshake connect(const Options &o) {
    if (!is_valid_topic_name(topic_))
      return Handshake::kBadName;

    Fd own_fd = create_sealed("zc" + topic_ + "#sub", sizeof(typename L::SubscriberBlock));
    own_      = Mapping::map(own_fd, sizeof(typename L::SubscriberBlock), Access::kReadWrite);
    Fd own_ro = reopen_read_only(own_fd);

    if (!own_ || !own_ro)
      return Handshake::kBadObjects;

    auto *own = L::template construct<typename L::SubscriberBlock>(own_.get());

    sockaddr_un     a;
    const socklen_t len   = detail::socket_address(topic_, a);
    const auto      until = std::chrono::steady_clock::now() + o.timeout;

    for (;;) {
      sock_.reset(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0));
      if (sock_ && ::connect(sock_.get(), reinterpret_cast<sockaddr *>(&a), len) == 0)
        break;
      if (std::chrono::steady_clock::now() > until)
        return Handshake::kNoServer;
      ::usleep(1000);
    }

    const detail::Hello hello{
        kMagic, kLayoutVersion, L::fingerprint(), o.subscriber.type_id, o.slot, 0};
    const int fd = own_ro.get();

    if (!detail::send_with_fds(sock_.get(), &hello, sizeof hello, &fd, 1))
      return Handshake::kProtocol;

    detail::Welcome w{};
    std::vector<Fd> fds;

    for (;;) {
      const ssize_t n = detail::recv_with_fds(sock_.get(), &w, sizeof w, fds);
      if (n == static_cast<ssize_t>(sizeof w))
        break;
      if (n == 0 || (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK))
        return Handshake::kProtocol;

      const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
          until - std::chrono::steady_clock::now());
      if (left.count() <= 0)
        return Handshake::kTimeout;

      pollfd p{sock_.get(), POLLIN, 0};
      ::poll(&p, 1, static_cast<int>(left.count()));
    }

    if (w.magic != kMagic)
      return Handshake::kProtocol;
    if (w.status != static_cast<std::uint32_t>(Handshake::kOk))
      return static_cast<Handshake>(w.status);
    if (fds.size() != 2)
      return Handshake::kProtocol;

    block_ = Mapping::map(fds[0], sizeof(typename L::PublisherBlock), Access::kReadOnly);
    pool_  = Mapping::map(fds[1], sizeof(typename L::Pool), Access::kReadOnly);

    if (!block_ || !pool_)
      return Handshake::kBadObjects;

    typename SubscriberT::Wiring wiring;
    wiring.block = static_cast<const typename L::PublisherBlock *>(block_.get());
    wiring.pool  = static_cast<const typename L::Pool *>(pool_.get());
    wiring.own   = own;
    wiring.slot  = w.slot;
    wiring.epoch = w.epoch;

    wiring.context         = this;
    wiring.publisher_alive = [](const void *self) {
      return static_cast<const TopicClient *>(self)->publisher_alive();
    };

    slot_ = w.slot;
    sub_.emplace(wiring, o.subscriber);
    return sub_->state() == SubscriberState::kRefused ? Handshake::kBadObjects : Handshake::kOk;
  }

  std::string topic_;
  Handshake   status_ = Handshake::kProtocol;
  unsigned    slot_   = 0;

  Fd      sock_;
  Mapping own_;
  Mapping block_;
  Mapping pool_;

  std::optional<SubscriberT> sub_; // last: destroyed first, while still mapped
};

} // namespace zc::direct::posix
