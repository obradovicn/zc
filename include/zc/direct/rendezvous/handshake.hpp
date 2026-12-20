// The messages of the join handshake between a TopicClient and a TopicServer, and its possible outcomes.
//
//   client -> server   Hello     magic, version, layout fingerprint, type id, wanted slot
//   server -> client   Welcome   status (Handshake), slot, epoch
//
// Descriptors travel with the messages (posix/unix_socket.hpp), not inside them.
#pragma once

#include <cstdint>

namespace zc::direct::posix {

inline constexpr std::uint32_t kAnySlot = 0xFFFF'FFFF;

enum class Handshake : std::uint32_t {
  kOk = 0,
  kBadName,        // the topic name breaks the naming rules
  kNoServer,       // nobody publishes the topic (within the timeout)
  kTimeout,        // the server did not answer in time
  kProtocol,       // malformed message
  kLayoutMismatch, // other Config or library version
  kTypeMismatch,   // other sample type
  kDenied,         // the server's access rule refused this process
  kNoSlot,         // no free slot (or the requested one is taken)
  kBadObjects,     // an object is missing, unsealed, too small or untagged
};

constexpr const char *to_string(Handshake h) {
  switch (h) {
  case Handshake::kOk:
    return "ok";
  case Handshake::kBadName:
    return "bad topic name";
  case Handshake::kNoServer:
    return "no publisher";
  case Handshake::kTimeout:
    return "timeout";
  case Handshake::kProtocol:
    return "protocol error";
  case Handshake::kLayoutMismatch:
    return "layout mismatch";
  case Handshake::kTypeMismatch:
    return "type mismatch";
  case Handshake::kDenied:
    return "access denied";
  case Handshake::kNoSlot:
    return "no free slot";
  case Handshake::kBadObjects:
    return "bad shared objects";
  }
  return "?";
}

namespace detail {

struct Hello {
  std::uint32_t magic;
  std::uint32_t version;
  std::uint64_t fingerprint;
  std::uint64_t type_id; // 0: any
  std::uint32_t slot;    // kAnySlot: any
  std::uint32_t reserved;
};

struct Welcome {
  std::uint32_t magic;
  std::uint32_t status; // Handshake
  std::uint32_t slot;
  std::uint32_t epoch;
};

} // namespace detail

} // namespace zc::direct::posix
