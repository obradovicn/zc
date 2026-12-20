// The wire format of a split virtqueue in shared memory, virtio style: the driver side posts buffers in `avail`,
// the device side takes them and returns them in `used`. Plain structs only: the direct channels (zc/direct)
// are built on them.
#pragma once

#include <atomic>
#include <cstdint>

namespace zc::virtio {

inline constexpr std::uint16_t kDescRead  = 0; // device only reads the buffer
inline constexpr std::uint16_t kDescWrite = 2; // device fills the buffer

// 16 bytes as in virtio; `tag` replaces the unused `next` field.
struct Desc {
  std::uint64_t addr;
  std::uint32_t len;
  std::uint16_t flags;
  std::uint16_t tag; // set by the driver, opaque to the ring
};

// Same size as virtio's {u32 id; u32 len}; the id is below 2^16, so its upper
// half carries the tag.
struct UsedElem {
  std::uint16_t id;
  std::uint16_t tag; // set by the device, opaque to the ring
  std::uint32_t len;
};

template <std::uint16_t N> struct Avail {
  std::atomic<std::uint16_t> flags;
  std::atomic<std::uint16_t> idx;
  std::uint16_t              ring[N];
};

template <std::uint16_t N> struct Used {
  std::atomic<std::uint16_t> flags;
  std::atomic<std::uint16_t> idx;
  UsedElem                   ring[N];
};

static_assert(sizeof(Desc) == 16);
static_assert(sizeof(UsedElem) == 8);
static_assert(sizeof(Avail<8>) == 4 + 8 * 2);
static_assert(sizeof(Used<8>) == 4 + 8 * 8);
static_assert(std::atomic<std::uint16_t>::is_always_lock_free);

} // namespace zc::virtio
