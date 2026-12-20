// The configuration with its defaults filled in, and the rules it must satisfy, checked once at compile time.
// What a user writes is described in config/config.hpp.
#pragma once

#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "zc/core/types.hpp"
#include "zc/direct/common/basics.hpp"
#include "zc/direct/config/config.hpp"

namespace zc::direct {

namespace detail {

template <class C, class = void>
struct PoolOf : std::integral_constant<unsigned, C::kSubscribers * C::kGrant + C::kWorking> {};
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
  static constexpr unsigned      kSubscribers = Cfg::kSubscribers;
  static constexpr unsigned      kGrant       = Cfg::kGrant;
  static constexpr unsigned      kWorking     = Cfg::kWorking;
  static constexpr std::uint16_t kRing        = Cfg::kRing;
  static constexpr std::size_t   kBufferSize  = Cfg::kBufferSize;

  static constexpr unsigned    kPool          = detail::PoolOf<Cfg>::value;
  static constexpr Integrity   kIntegrity     = detail::IntegrityOf<Cfg>::value;
  static constexpr bool        kSealPublished = detail::SealOf<Cfg>::value;
  static constexpr std::size_t kBufferAlign   = kSealPublished ? kPageSize : kCacheLine;

  // Pool size at which no subscriber can cost another one, or the publisher, a
  // buffer: even while every subscriber pins its whole grant, loan() finds a free
  // buffer, since the application then holds fewer than kWorking loans.
  static constexpr unsigned kIsolationMinimum = kSubscribers * kGrant + kWorking;
  static constexpr bool     kIsolated         = kPool >= kIsolationMinimum;

  // The publisher takes a channel's returns back once it holds this many
  // descriptors: one cache line of used-ring entries per look, so the
  // subscriber's writes stay out of the publisher's cache on the hot path.
  static constexpr unsigned kReapBatch = kGrant < 8 ? kGrant : 8;

  static_assert(kSubscribers >= 1 && kSubscribers <= 32, "a Mask holds at most 32 channels");
  static_assert(kGrant >= 1 && kWorking >= 1);

  static_assert(is_pow2(kRing) && kRing <= 0x8000, "kRing must be a power of two of at most 32768");
  static_assert(kRing >= kGrant, "the ring must hold the whole grant");

  static_assert(kPool >= 1 && kPool < kNone, "buffer ids are 16 bit");
  static_assert(kBufferSize > 0 && kBufferSize % kBufferAlign == 0,
                "kBufferSize must be a multiple of the cache line (of the "
                "page size with kSealPublished)");

  static_assert(kIsolated || detail::OvercommitOf<Cfg>::value,
                "the pool is overcommitted: stuck subscribers could leave the "
                "publisher without a buffer. Enlarge kPool, shrink kGrant or "
                "kWorking, or set kOvercommit = true to accept that.");
};

} // namespace zc::direct
