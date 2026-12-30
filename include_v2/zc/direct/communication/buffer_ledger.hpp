// v2 of zc/direct/communication/buffer_ledger.hpp: BufferLedgerV2 behind the
// interface of BufferLedger, plus the history. It takes the place of the
// original when include_v2/ comes before include/ on the include path; SlotTx
// then runs on it unchanged. See publisher.hpp beside it.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

#include "zc/core/types.hpp"
#include "zc/direct/communication/buffer_ledger_v2.hpp"

namespace zc::direct {

template <std::size_t kPool, unsigned kWorking> class BufferLedger {
public:
  void fill() { v2_.fill(); }

  bool working_full() const { return v2_.working_full(); }
  bool lend(std::uint16_t &id, std::uint32_t &) { return v2_.lend(id); }
  bool is_lent(std::uint16_t id, std::uint32_t) const { return v2_.is_pending(id); }
  void unloan(std::uint16_t) {} // v2 moves the buffer in one step, in hold()
  void return_loan(std::uint16_t id, std::uint32_t) { v2_.cancel(id); }

  void hold(std::uint16_t id, Mask holders) { v2_.publish(id, holders); }
  void hold_and_keep(std::uint16_t id, Mask holders, std::size_t last) {
    v2_.publish_and_keep(id, holders, last);
  }
  void add_holder(std::uint16_t id, unsigned slot) { v2_.add_holder(id, slot); }
  void drop_holder(std::uint16_t id, unsigned slot) { v2_.drop_holder(id, slot); }
  void drop_slot(unsigned slot, unsigned &held) {
    v2_.drop_slot(slot);
    held = 0;
  }

  std::uint16_t oldest_kept() const { return v2_.oldest_kept(); }
  std::uint16_t newest_kept() const { return v2_.newest_kept(); }
  std::uint16_t kept_after(std::uint16_t id) const { return v2_.kept_after(id); }
  std::size_t   kept_count() const { return v2_.kept_count(); }

  std::size_t free_count() const { return v2_.free_count(); }
  unsigned    loans_out() const { return static_cast<unsigned>(v2_.pending_count()); }

  template <std::size_t N> bool audit(std::array<unsigned, N> &per_slot) const {
    return v2_.audit(per_slot);
  }

private:
  BufferLedgerV2<kPool, kWorking> v2_;
};

} // namespace zc::direct
