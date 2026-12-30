// The configuration with its defaults filled in, and the rules it must satisfy, checked once at compile time.
// What a user writes is described in config/config.hpp.
//
// This is v2: it takes the place of include/zc/direct/config/traits.hpp when include_v2/ comes before include/
// on the include path. It adds a grant for each slot. Instead of kGrant, which is the same for all, write
//
//   static constexpr unsigned kGrants[] = {2, 2, 8}; // control, live picture, logger
//
// with one number per slot. The pool then needs 2 + 2 + 8 + kWorking buffers, where kGrant = 8 would need
// 3 * 8 + kWorking. The isolation rule is the same as before: with every subscriber stuck on its whole grant,
// there is still a buffer for the publisher. That only holds because a grant is
//
//   fixed here, not asked for when joining: a greedy subscriber could leave nothing for a later one
//   never lent to another slot, not even while its own slot is empty
//
// A slot with more than the smallest grant is reserved: a subscriber gets it only by asking for its number.
// With kGrant everything is as in the original, including the layout fingerprint.
#pragma once

#include <cstddef>
#include <cstdint>
#include <iterator>
#include <type_traits>

#include "zc/core/types.hpp"
#include "zc/direct/common/basics.hpp"
#include "zc/direct/config/config.hpp"

namespace zc::direct {

namespace detail {

template <class C, class = void> struct HasGrant : std::false_type {};
template <class C> struct HasGrant<C, std::void_t<decltype(C::kGrant)>> : std::true_type {};

// The grant of each slot: kGrant for all of them, or kGrants[slot].
template <class C, class = void> struct GrantOf {
  static constexpr bool     kPerSlot = false;
  static constexpr unsigned of(unsigned) { return C::kGrant; }
};
template <class C> struct GrantOf<C, std::void_t<decltype(C::kGrants)>> {
  static_assert(std::size(C::kGrants) == C::kSubscribers, "kGrants needs one number for each slot");
  static_assert(!HasGrant<C>::value, "give kGrant or kGrants, not both");

  static constexpr bool     kPerSlot = true;
  static constexpr unsigned of(unsigned slot) { return C::kGrants[slot]; }
};

struct GrantSummary {
  unsigned smallest = ~0u;
  unsigned largest  = 0;
  unsigned sum      = 0;
};

template <class C> constexpr GrantSummary summary_of_grants() {
  GrantSummary s;
  for (unsigned c = 0; c < C::kSubscribers; ++c) {
    const unsigned g = GrantOf<C>::of(c);
    s.smallest       = g < s.smallest ? g : s.smallest;
    s.largest        = g > s.largest ? g : s.largest;
    s.sum += g;
  }
  return s;
}

template <class C, class = void>
struct PoolOf : std::integral_constant<unsigned, summary_of_grants<C>().sum + C::kWorking> {};
template <class C>
struct PoolOf<C, std::void_t<decltype(C::kPool)>> : std::integral_constant<unsigned, C::kPool> {};

template <class C, class = void>
struct IntegrityOf : std::integral_constant<Integrity, Integrity::kQM> {};
template <class C>
struct IntegrityOf<C, std::void_t<decltype(C::kIntegrity)>>
    : std::integral_constant<Integrity, C::kIntegrity> {};

template <class C, class = void> struct SealOf : std::false_type {};
template <class C>
struct SealOf<C, std::void_t<decltype(C::kSealPublished)>> : std::bool_constant<C::kSealPublished> {
};

template <class C, class = void> struct OvercommitOf : std::false_type {};
template <class C>
struct OvercommitOf<C, std::void_t<decltype(C::kOvercommit)>> : std::bool_constant<C::kOvercommit> {
};

} // namespace detail

// The configuration with defaults filled in and every rule checked once.
template <class Cfg> struct Traits {
private:
  static constexpr detail::GrantSummary kSummary = detail::summary_of_grants<Cfg>();

public:
  static constexpr unsigned      kSubscribers = Cfg::kSubscribers;
  static constexpr unsigned      kGrant       = kSummary.largest;
  static constexpr unsigned      kWorking     = Cfg::kWorking;
  static constexpr std::uint16_t kRing        = Cfg::kRing;
  static constexpr std::size_t   kBufferSize  = Cfg::kBufferSize;

  static constexpr unsigned    kPool          = detail::PoolOf<Cfg>::value;
  static constexpr Integrity   kIntegrity     = detail::IntegrityOf<Cfg>::value;
  static constexpr bool        kSealPublished = detail::SealOf<Cfg>::value;
  static constexpr std::size_t kBufferAlign   = kSealPublished ? kPageSize : kCacheLine;

  // Buffers the subscriber in this slot may pin at once. kGrant is the largest of them.
  static constexpr bool     kGrantPerSlot  = detail::GrantOf<Cfg>::kPerSlot;
  static constexpr unsigned kSmallestGrant = kSummary.smallest;
  static constexpr unsigned grant(unsigned slot) { return detail::GrantOf<Cfg>::of(slot); }

  // Whether a subscriber that asks for any slot may get this one. A larger grant was put there for somebody:
  // whoever takes it by chance would shut that subscriber out.
  static constexpr bool given_to_anyone(unsigned slot) { return grant(slot) == kSmallestGrant; }

  // Pool size at which no subscriber can cost another one, or the publisher, a
  // buffer: even while every subscriber pins its whole grant, loan() finds a free
  // buffer, since the application then holds fewer than kWorking loans.
  static constexpr unsigned kIsolationMinimum = kSummary.sum + kWorking;
  static constexpr bool     kIsolated         = kPool >= kIsolationMinimum;

  // The publisher takes a slot's returns back once it holds this many
  // descriptors: one cache line of used-ring entries per look, so the
  // subscriber's writes stay out of the publisher's cache on the hot path.
  static constexpr unsigned kReapBatch = kGrant < 8 ? kGrant : 8;
  static constexpr unsigned reap_batch(unsigned slot) { return grant(slot) < 8 ? grant(slot) : 8; }

  static_assert(kSubscribers >= 1 && kSubscribers <= 32, "a Mask holds at most 32 slots");
  static_assert(kSmallestGrant >= 1, "every slot needs a grant of at least 1");
  static_assert(kWorking >= 1);

  static_assert(is_pow2(kRing) && kRing <= 0x8000, "kRing must be a power of two of at most 32768");
  static_assert(kRing >= kGrant, "the ring must hold the whole grant (the largest one)");

  static_assert(kPool >= 1 && kPool < kNone, "buffer ids are 16 bit");
  static_assert(kBufferSize > 0 && kBufferSize % kBufferAlign == 0,
                "kBufferSize must be a multiple of the cache line (of the "
                "page size with kSealPublished)");

  static_assert(kIsolated || detail::OvercommitOf<Cfg>::value,
                "the pool is overcommitted: stuck subscribers could leave the "
                "publisher without a buffer. Enlarge kPool, shrink kGrant(s) or "
                "kWorking, or set kOvercommit = true to accept that.");
};

} // namespace zc::direct
