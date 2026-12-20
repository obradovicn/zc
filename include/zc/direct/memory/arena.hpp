// Variable-size parts of a sample, and the allocator that lays them out.
//
// A typed sample is its fixed part T at the start of the buffer, followed by
// the contents of its sequences and strings. A sequence field holds an offset
// and a count, both relative to the start of the sample, never a pointer, so
// the sample means the same in every mapping. The publisher fills the space
// after T with an Arena (a bump allocator over the loaned buffer); the
// subscriber reads it through a SampleView, which checks every offset and
// count against the sample's size before it hands out a span: a sample from a
// faulty publisher can never make a reader step outside the buffer.
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <string_view>
#include <type_traits>

#include "zc/direct/memory/checked_load.hpp"

namespace zc::direct {

// A field of a sample: `count` elements of T, `offset` bytes from the start of
// the sample.
template <class T> struct Seq {
  std::uint32_t offset = 0;
  std::uint32_t count  = 0;
};
using Str = Seq<char>; // UTF-8 bytes, not NUL-terminated

// A read-only run of elements; std::span is C++20.
template <class T> class Span {
public:
  constexpr Span() = default;
  constexpr Span(const T *data, std::size_t size) : data_(data), size_(size) {}

  constexpr const T    *data() const { return data_; }
  constexpr std::size_t size() const { return size_; }
  constexpr bool        empty() const { return size_ == 0; }
  constexpr const T    &operator[](std::size_t i) const { return data_[i]; }
  constexpr const T    *begin() const { return data_; }
  constexpr const T    *end() const { return data_ + size_; }

private:
  const T    *data_ = nullptr;
  std::size_t size_ = 0;
};

// The bytes of one received sample, for checked access to its variable parts.
class SampleView {
public:
  constexpr SampleView() = default;
  constexpr SampleView(const std::uint8_t *base, std::size_t size) : base_(base), size_(size) {}

  const std::uint8_t *data() const { return base_; }
  std::size_t         size() const { return size_; }

  // The elements of `field`, or nullopt when they are not entirely inside the
  // sample, misaligned, or more than `max_count`.
  template <class T>
  std::optional<Span<T>>
  view(const Seq<T> &field,
       std::size_t   max_count = std::numeric_limits<std::uint32_t>::max()) const {
    static_assert(std::is_trivially_copyable_v<T>);

    const Seq<T> f = load_once(field); // the field lives in the shared buffer
    if (f.count == 0)
      return Span<T>{};

    if (f.count > max_count || f.offset > size_ || f.offset % alignof(T) != 0 ||
        f.count > (size_ - f.offset) / sizeof(T))
      return std::nullopt;

    return Span<T>(reinterpret_cast<const T *>(base_ + f.offset), f.count);
  }

  std::optional<std::string_view>
  text(const Str &field, std::size_t max_count = std::numeric_limits<std::uint32_t>::max()) const {
    const auto s = view(field, max_count);
    if (!s)
      return std::nullopt;
    return std::string_view(s->data(), s->size());
  }

  // True when `field` is valid; for generated validate() functions.
  template <class T> bool check(const Seq<T> &field, std::size_t max_count) const {
    return view(field, max_count).has_value();
  }

private:
  const std::uint8_t *base_ = nullptr;
  std::size_t         size_ = 0;
};

// Bump allocator over one loaned buffer: places variable parts after the fixed
// part and sets the fields that point at them. Nothing is ever freed; the
// whole arena goes with the sample.
class Arena {
public:
  constexpr Arena() = default;
  Arena(std::uint8_t *base, std::size_t capacity, std::size_t used)
      : base_(base), capacity_(capacity), used_(used) {}

  // Room for `count` elements of T; sets `field` to it. nullptr (and `field`
  // untouched) when the buffer is full.
  template <class T> T *allocate(Seq<T> &field, std::size_t count) {
    static_assert(std::is_trivially_copyable_v<T>);

    const std::size_t start = (used_ + alignof(T) - 1) / alignof(T) * alignof(T);

    if (base_ == nullptr || start > capacity_ || count > (capacity_ - start) / sizeof(T) ||
        count > std::numeric_limits<std::uint32_t>::max())
      return nullptr;

    used_        = start + count * sizeof(T);
    field.offset = static_cast<std::uint32_t>(start);
    field.count  = static_cast<std::uint32_t>(count);

    return reinterpret_cast<T *>(base_ + start);
  }

  template <class T> bool assign(Seq<T> &field, const T *source, std::size_t count) {
    T *p = allocate(field, count);
    if (p == nullptr && count != 0)
      return false;

    if (count != 0)
      std::memcpy(p, source, count * sizeof(T));
    return true;
  }

  bool assign(Str &field, std::string_view text) { return assign(field, text.data(), text.size()); }

  std::size_t used() const { return used_; }
  std::size_t capacity() const { return capacity_; }
  std::size_t available() const { return capacity_ - used_; }

private:
  std::uint8_t *base_     = nullptr;
  std::size_t   capacity_ = 0;
  std::size_t   used_     = 0;
};

} // namespace zc::direct
