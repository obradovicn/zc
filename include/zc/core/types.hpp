// Basic vocabulary shared by every layer of the library.
#pragma once

#include <cstddef>
#include <cstdint>

#ifndef ZC_CACHE_LINE
#define ZC_CACHE_LINE 64
#endif

namespace zc {

inline constexpr std::size_t kCacheLine = ZC_CACHE_LINE;

// "No index" marker for buffers and descriptors.
inline constexpr std::uint16_t kNone = 0xFFFF;

// Set of participants: bit p set means participant p.
using Mask = std::uint32_t;

constexpr Mask bit(unsigned participant) {
  return Mask{1} << participant;
}

constexpr bool is_pow2(std::size_t n) {
  return n != 0 && (n & (n - 1)) == 0;
}

} // namespace zc
