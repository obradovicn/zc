// Where a subscriber stands in its life: the states it moves through, and why a join can be refused.
//
//   kJoining -> kServing -> one of kRevoked, kPublisherGone, kBroken, kLeft;  kRefused when it cannot join.
// Only kJoining and kServing can change; the other states are final.
#pragma once

#include <cstdint>

namespace zc::direct {

enum class SubscriberState : std::uint8_t {
  kJoining,       // waiting for the publisher to serve this incarnation
  kServing,       // samples flow
  kRevoked,       // the publisher closed or cut off this incarnation
  kPublisherGone, // the publisher shut down or was killed (and everything it
                  // delivered was taken), or restarted
  kRefused,       // could not join: see refusal()
  kBroken,        // the publisher posted something impossible
  kLeft,          // left gracefully
};

enum class Refusal : std::uint8_t {
  kNone,
  kSlotBusy,     // the slot is held by another Subscriber; asked for any slot: every slot is
  kBadObjects,   // a mapping is missing or not what the layout expects
  kNotReady,     // reserved (a subscriber now waits for its publisher)
  kTypeMismatch, // the publisher publishes another type
};

constexpr const char *to_string(SubscriberState s) {
  switch (s) {
  case SubscriberState::kJoining:
    return "joining";
  case SubscriberState::kServing:
    return "serving";
  case SubscriberState::kRevoked:
    return "revoked";
  case SubscriberState::kPublisherGone:
    return "publisher gone";
  case SubscriberState::kRefused:
    return "refused";
  case SubscriberState::kBroken:
    return "broken";
  case SubscriberState::kLeft:
    return "left";
  }
  return "?";
}

} // namespace zc::direct
