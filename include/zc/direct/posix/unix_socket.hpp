// Abstract UNIX sockets and the passing of file descriptors through them (Linux).
//
// Messages are SOCK_SEQPACKET: one send is one receive, with its descriptors attached as SCM_RIGHTS ancillary
// data, so no framing is needed. The peer process can be identified by a pidfd taken from the socket itself.
#pragma once

#include <poll.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <unistd.h>

#include <cstddef>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include "zc/direct/posix/memfd.hpp"

namespace zc::direct::posix::detail {

// TODO: give description and a tutorial with example for this kind of socket
// TODO: why is sun_path[0] = 0?
inline socklen_t socket_address(std::string_view topic, sockaddr_un &a) {
  std::memset(&a, 0, sizeof a);
  a.sun_family = AF_UNIX;

  const std::string name = "zc" + std::string(topic); // abstract: sun_path[0] = 0
  std::memcpy(a.sun_path + 1, name.data(), name.size());

  return static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + 1 + name.size());
}

inline bool send_with_fds(int sock, const void *data, std::size_t bytes, const int *fds,
                          std::size_t count) {
  iovec io{const_cast<void *>(data), bytes};

  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int) * 4)] = {};

  msghdr m{};
  m.msg_iov    = &io;
  m.msg_iovlen = 1;

  if (count > 0) {
    m.msg_control    = control;
    m.msg_controllen = CMSG_SPACE(sizeof(int) * count);
    cmsghdr *c       = CMSG_FIRSTHDR(&m);
    c->cmsg_level    = SOL_SOCKET;
    c->cmsg_type     = SCM_RIGHTS;
    c->cmsg_len      = CMSG_LEN(sizeof(int) * count);
    std::memcpy(CMSG_DATA(c), fds, sizeof(int) * count);
  }

  return ::sendmsg(sock, &m, MSG_NOSIGNAL) == static_cast<ssize_t>(bytes);
}

// Receives one message and the descriptors attached to it (at most 4).
// Returns the byte count, 0 on EOF, -1 on error (errno EAGAIN: nothing yet).
inline ssize_t recv_with_fds(int sock, void *data, std::size_t bytes, std::vector<Fd> &fds) {
  iovec io{data, bytes};

  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int) * 4)] = {};

  msghdr m{};
  m.msg_iov        = &io;
  m.msg_iovlen     = 1;
  m.msg_control    = control;
  m.msg_controllen = sizeof control;

  const ssize_t n = ::recvmsg(sock, &m, MSG_CMSG_CLOEXEC | MSG_DONTWAIT);

  for (cmsghdr *c = CMSG_FIRSTHDR(&m); n >= 0 && c != nullptr; c = CMSG_NXTHDR(&m, c)) {
    if (c->cmsg_level != SOL_SOCKET || c->cmsg_type != SCM_RIGHTS)
      continue;

    const std::size_t k = (c->cmsg_len - CMSG_LEN(0)) / sizeof(int);
    for (std::size_t i = 0; i < k; ++i) {
      int fd = -1;
      std::memcpy(&fd, CMSG_DATA(c) + i * sizeof(int), sizeof fd);
      fds.emplace_back(fd);
    }
  }

  if (n >= 0 && (m.msg_flags & (MSG_TRUNC | MSG_CTRUNC)) != 0)
    return -1;
  return n;
}

// The peer process as a pidfd: from the socket itself where the kernel can, else by its pid.
inline Fd peer_pidfd(int sock, pid_t pid) {
#ifdef SO_PEERPIDFD
  int       fd  = -1;
  socklen_t len = sizeof fd;

  if (::getsockopt(sock, SOL_SOCKET, SO_PEERPIDFD, &fd, &len) == 0 && fd >= 0)
    return Fd(fd);
#endif
  return Fd(static_cast<int>(::syscall(SYS_pidfd_open, pid, 0)));
}

inline bool readable(int fd) {
  pollfd p{fd, POLLIN, 0};
  return ::poll(&p, 1, 0) == 1;
}

} // namespace zc::direct::posix::detail
