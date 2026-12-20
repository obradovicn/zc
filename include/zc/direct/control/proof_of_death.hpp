// Proof that a subscriber incarnation can no longer touch its channel. Only
// with it does Publisher::reset() take back what that incarnation held: taking
// buffers back from a subscriber that is merely slow would change data under
// it, i.e. harm it for a wrong verdict.
#pragma once

#include <cstdint>
#include <optional>

#if defined(__linux__)
#include <poll.h>
#endif

namespace zc::direct {

class ProofOfDeath {
public:
  unsigned      slot() const { return slot_; }
  std::uint32_t epoch() const { return epoch_; }

#if defined(__linux__)
  // Verifiable: a pidfd becomes readable once its process has exited.
  static std::optional<ProofOfDeath> from_pidfd(int pidfd, unsigned slot, std::uint32_t epoch) {
    pollfd p{pidfd, POLLIN, 0};
    if (pidfd < 0 || ::poll(&p, 1, 0) != 1 || (p.revents & POLLIN) == 0)
      return std::nullopt;
    return ProofOfDeath(slot, epoch);
  }
#endif

  // Not verifiable: the caller vouches for it, for example after joining the
  // thread that ran the subscriber. A wrong claim harms that subscriber.
  static ProofOfDeath unverified(unsigned slot, std::uint32_t epoch) {
    return ProofOfDeath(slot, epoch);
  }

private:
  ProofOfDeath(unsigned slot, std::uint32_t epoch) : slot_(slot), epoch_(epoch) {}

  unsigned      slot_;
  std::uint32_t epoch_;
};

} // namespace zc::direct
