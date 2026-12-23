// CRC-32C (Castagnoli), the CRC that iSCSI and ext4 use: crc32c("123456789", 9) == 0xE3069283.
// A channel with crc = true carries it in the 4 bytes after each sample.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

namespace zc::idl {

namespace detail {
constexpr std::array<std::uint32_t, 256> crc32c_table() {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t i = 0; i < 256; ++i) {
    std::uint32_t c = i;
    for (int k = 0; k < 8; ++k)
      c = (c & 1u) != 0 ? (c >> 1) ^ 0x82F6'3B78u : c >> 1;
    table[i] = c;
  }
  return table;
}

inline constexpr std::array<std::uint32_t, 256> kCrc32cTable = crc32c_table();
} // namespace detail

inline std::uint32_t crc32c(const void *data, std::size_t size) {
  const auto   *p = static_cast<const unsigned char *>(data);
  std::uint32_t c = 0xFFFF'FFFFu;
  for (std::size_t i = 0; i < size; ++i)
    c = detail::kCrc32cTable[(c ^ p[i]) & 0xFFu] ^ (c >> 8);
  return c ^ 0xFFFF'FFFFu;
}

} // namespace zc::idl
