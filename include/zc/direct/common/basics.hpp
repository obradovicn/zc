// Compiler hints and the page size, shared by every unit of zc::direct.
#pragma once

#include <cstddef>

// Keeps rare paths (membership changes, faults) out of the hot loops' registers.
#if defined(__GNUC__) || defined(__clang__)
#define ZC_COLD       [[gnu::cold, gnu::noinline]]
#define ZC_HOT_INLINE [[gnu::always_inline]] inline
#else
#define ZC_COLD
#define ZC_HOT_INLINE inline
#endif

namespace zc::direct {

inline constexpr std::size_t kPageSize = 4096;

} // namespace zc::direct
