// Page-granular memory services.
//
//   PageMemory  zeroed, page-aligned memory: page alignment lets kSealPublished protect single buffers.
//   protect()   changes the protection of whole pages. Optional sealing of published buffers
//               (Config::kSealPublished): the publisher's own mapping of a buffer is read-only from publish()
//               until the buffer is lent out again, so the publishing application cannot change a sample its
//               subscribers are reading. Costs two mprotect() calls per sample; meant for large samples where
//               that is small against the payload.
#pragma once

#include <cstddef>
#include <cstring>
#include <new>
#include <utility>

#if defined(__unix__)
#include <sys/mman.h>
#endif

#include "zc/direct/common/basics.hpp"

namespace zc::direct::detail {

// Zeroed, page-aligned memory: page alignment lets kSealPublished protect
// single buffers.
class PageMemory {
public:
  PageMemory() = default;
  explicit PageMemory(std::size_t bytes) : bytes_(round_up(bytes)) {
#if defined(__unix__)
    void *p = ::mmap(nullptr, bytes_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    data_   = p == MAP_FAILED ? nullptr : p;
#else
    data_ = ::operator new(bytes_, std::align_val_t{kPageSize});
    std::memset(data_, 0, bytes_);
#endif
  }

  PageMemory(PageMemory &&o) noexcept
      : data_(std::exchange(o.data_, nullptr)), bytes_(std::exchange(o.bytes_, 0)) {}
  PageMemory &operator=(PageMemory &&o) noexcept {
    if (this != &o) {
      free();
      data_  = std::exchange(o.data_, nullptr);
      bytes_ = std::exchange(o.bytes_, 0);
    }
    return *this;
  }

  ~PageMemory() { free(); }

  void       *get() const { return data_; }
  std::size_t size() const { return bytes_; }

private:
  static std::size_t round_up(std::size_t n) { return (n + kPageSize - 1) / kPageSize * kPageSize; }

  void free() {
    if (data_ == nullptr)
      return;

#if defined(__unix__)
    ::munmap(data_, bytes_);
#else
    ::operator delete(data_, std::align_val_t{kPageSize});
#endif

    data_ = nullptr;
  }

  void       *data_  = nullptr;
  std::size_t bytes_ = 0;
};

// Page-aligned `bytes` at `p`. Returns false when the platform refused.
inline bool protect(void *p, std::size_t bytes, bool writable) {
#if defined(__unix__)
  return ::mprotect(p, bytes, writable ? PROT_READ | PROT_WRITE : PROT_READ) == 0;
#else
  (void)p;
  (void)bytes;
  (void)writable;
  return false;
#endif
}

} // namespace zc::direct::detail
