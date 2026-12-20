// Reading memory that another party may be writing.
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace zc::direct {

namespace detail {
// The widest word that tiles T at its alignment.
template <class T> constexpr std::size_t once_word() {
  for (std::size_t w : {8, 4, 2})
    if (alignof(T) >= w && sizeof(T) % w == 0)
      return w;
  return 1;
}

template <std::size_t W> struct Word;
template <> struct Word<8> {
  using type = std::uint64_t;
};
template <> struct Word<4> {
  using type = std::uint32_t;
};
template <> struct Word<2> {
  using type = std::uint16_t;
};
template <> struct Word<1> {
  using type = std::uint8_t;
};
} // namespace detail

// Reads memory another party may be writing exactly once: the compiler may not
// re-read it after the value was checked. Whole aligned words, so a descriptor
// costs two loads (byte-wise copies would defeat store-to-load forwarding).
template <class T> T load_once(const T &shared) noexcept {
  static_assert(std::is_trivially_copyable_v<T>);
  using W                      = typename detail::Word<detail::once_word<T>()>::type;
  constexpr std::size_t kWords = sizeof(T) / sizeof(W);
  W                     words[kWords];
  const auto           *src = reinterpret_cast<const volatile W *>(&shared);

  for (std::size_t i = 0; i < kWords; ++i)
    words[i] = src[i];

  T value;
  std::memcpy(&value, words, sizeof(T));
  return value;
}

} // namespace zc::direct
