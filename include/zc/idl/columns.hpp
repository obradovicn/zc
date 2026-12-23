// What the views of a representation of its own are made of: fields at fixed offsets of a sample,
// read and written with memcpy, a column per field of a list, and a map in two sorted columns.
//
// The header of such a sample holds its scalar fields and, for a list or a map, the count. A count
// is read once and never above its capacity, so that a loop over a column cannot run past it.
#pragma once

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <string_view>
#include <type_traits>

#include "zc/direct/memory/checked_load.hpp"

namespace zc::idl {

template <class T> T load(const std::byte *at) {
  static_assert(std::is_trivially_copyable_v<T>);
  T value;
  std::memcpy(&value, at, sizeof value);
  return value;
}

template <class T> void store(std::byte *at, T value) {
  static_assert(std::is_trivially_copyable_v<T>);
  std::memcpy(at, &value, sizeof value);
}

// A count in the header, at a multiple of 4: read once, and never above the capacity.
inline std::uint32_t load_count(const std::byte *at, std::uint32_t capacity) {
  const std::uint32_t n = zc::direct::load_once(*reinterpret_cast<const std::uint32_t *>(at));
  return n < capacity ? n : capacity;
}

// Text of at most `capacity` characters, at most 255: a length byte, then the characters.
inline std::string_view load_text(const std::byte *at, std::uint8_t capacity) {
  const std::uint8_t n = zc::direct::load_once(*reinterpret_cast<const std::uint8_t *>(at));
  return std::string_view(reinterpret_cast<const char *>(at + 1), n < capacity ? n : capacity);
}

// False, and nothing written, when the text is longer than the capacity.
inline bool store_text(std::byte *at, std::uint8_t capacity, std::string_view text) {
  if (text.size() > capacity)
    return false;
  std::memcpy(at + 1, text.data(), text.size());
  store(at, static_cast<std::uint8_t>(text.size()));
  return true;
}

// An optional real that stores "absent" as NaN.
template <class T> std::optional<T> load_optional(const std::byte *at) {
  const T value = load<T>(at);
  if (std::isnan(value))
    return std::nullopt;
  return value;
}

template <class T> void store_optional(std::byte *at, std::optional<T> value) {
  store(at, value ? *value : std::numeric_limits<T>::quiet_NaN());
}

// Encodings of an element. An arithmetic type is stored as it is; a bool in a byte, 0 or 1.
struct Unorm8 { // a real in 0..1 in 8 bits: 0 is 0, 255 is 1
  using Stored = std::uint8_t;
};
struct Unorm16 { // a real in 0..1 in 16 bits
  using Stored = std::uint16_t;
};
struct Bit {}; // a bool in one bit; a column packs 8 to a byte, the first in the lowest bit

template <class E> struct Encoding {
  static_assert(std::is_arithmetic_v<E>,
                "an element is an arithmetic type, Unorm8, Unorm16 or Bit");
  using Value = E;

  static Value get(const std::byte *base, std::size_t i) { return load<E>(base + i * sizeof(E)); }
  static void  set(std::byte *base, std::size_t i, Value v) { store(base + i * sizeof(E), v); }
};

template <> struct Encoding<bool> {
  using Value = bool;

  static Value get(const std::byte *base, std::size_t i) {
    return load<std::uint8_t>(base + i) != 0;
  }
  static void set(std::byte *base, std::size_t i, Value v) { store(base + i, std::uint8_t{v}); }
};

namespace detail {
template <class U> struct UnormEncoding {
  using Stored = typename U::Stored;
  using Value  = float;

  static constexpr Stored kTop = std::numeric_limits<Stored>::max();

  static Value  decode(Stored s) { return static_cast<float>(s) / static_cast<float>(kTop); }
  static Stored encode(Value v) {
    if (!(v > 0.f)) // also NaN
      return 0;
    if (v >= 1.f)
      return kTop;
    return static_cast<Stored>(v * static_cast<float>(kTop) + 0.5f);
  }

  static Value get(const std::byte *base, std::size_t i) {
    return decode(load<Stored>(base + i * sizeof(Stored)));
  }
  static void set(std::byte *base, std::size_t i, Value v) {
    store(base + i * sizeof(Stored), encode(v));
  }
};
} // namespace detail

template <> struct Encoding<Unorm8> : detail::UnormEncoding<Unorm8> {};
template <> struct Encoding<Unorm16> : detail::UnormEncoding<Unorm16> {};

template <> struct Encoding<Bit> {
  using Value = bool;

  static Value get(const std::byte *base, std::size_t i) {
    return ((std::to_integer<unsigned>(base[i / 8]) >> (i % 8)) & 1u) != 0;
  }
  static void set(std::byte *base, std::size_t i, Value v) {
    const std::byte mask = std::byte{1} << (i % 8);
    base[i / 8]          = v ? (base[i / 8] | mask) : (base[i / 8] & ~mask);
  }
};

// The bytes a column of n elements takes.
template <class E> constexpr std::size_t column_bytes(std::size_t n) {
  if constexpr (std::is_same_v<E, Bit>)
    return (n + 7) / 8;
  else if constexpr (std::is_same_v<E, Unorm8> || std::is_same_v<E, Unorm16>)
    return n * sizeof(typename E::Stored);
  else
    return n * sizeof(E);
}

// The column of one field of a list. A Column<E> writes and spans the capacity; a Column<const E>
// reads and spans the count the view read. operator[] takes an index below size().
template <class E> class Column {
  using Enc = Encoding<E>;

public:
  using Value = typename Enc::Value;

  // Element i, to read or to assign.
  class Ref {
  public:
    operator Value() const { return Enc::get(base_, i_); }

    Ref &operator=(Value v) {
      Enc::set(base_, i_, v);
      return *this;
    }
    Ref &operator=(const Ref &other) { return *this = static_cast<Value>(other); }

  private:
    friend class Column;
    Ref(std::byte *base, std::size_t i) : base_(base), i_(i) {}

    std::byte  *base_;
    std::size_t i_;
  };

  Column(std::byte *base, std::size_t size) : base_(base), size_(size) {}

  std::size_t size() const { return size_; }
  Ref         operator[](std::size_t i) const { return Ref(base_, i); }

private:
  std::byte  *base_;
  std::size_t size_;
};

template <class E> class Column<const E> {
  using Enc = Encoding<E>;

public:
  using Value = typename Enc::Value;

  Column(const std::byte *base, std::size_t size) : base_(base), size_(size) {}

  std::size_t size() const { return size_; }
  Value       operator[](std::size_t i) const { return Enc::get(base_, i); }

private:
  const std::byte *base_;
  std::size_t      size_;
};

namespace detail {
// The value of `key` in n entries with ascending keys, by binary search.
template <class K, class V>
std::optional<typename Encoding<V>::Value> find(const std::byte *keys, const std::byte *values,
                                                std::size_t n, typename Encoding<K>::Value key) {
  std::size_t lo = 0, hi = n;
  while (lo < hi) {
    const std::size_t mid = lo + (hi - lo) / 2;
    if (Encoding<K>::get(keys, mid) < key)
      lo = mid + 1;
    else
      hi = mid;
  }
  if (lo < n && !(key < Encoding<K>::get(keys, lo)))
    return Encoding<V>::get(values, lo);
  return std::nullopt;
}
} // namespace detail

// A map in two columns, the keys ascending, its count in the header. A SortedMap<K, V> writes; a
// SortedMap<const K, const V> reads, and reads the count once.
template <class K, class V> class SortedMap {
public:
  using Key   = typename Encoding<K>::Value;
  using Value = typename Encoding<V>::Value;

  SortedMap(std::byte *count, std::byte *keys, std::byte *values, std::uint32_t capacity)
      : count_(count), keys_(keys), values_(values), capacity_(capacity) {}

  std::size_t size() const { return load_count(count_, capacity_); }
  Key         key(std::size_t i) const { return Encoding<K>::get(keys_, i); }
  Value       value(std::size_t i) const { return Encoding<V>::get(values_, i); }

  std::optional<Value> find(Key key) const {
    return detail::find<K, V>(keys_, values_, size(), key);
  }

  // loan() does not clear a sample: clear() the map before the first insert().
  void clear() { store(count_, std::uint32_t{0}); }

  // Appends an entry. False, and nothing changed, when the map is full or the key is not above the last.
  bool insert(Key key, Value value) {
    const std::uint32_t n = load<std::uint32_t>(count_);
    if (n >= capacity_ || (n > 0 && !(Encoding<K>::get(keys_, n - 1) < key)))
      return false;
    Encoding<K>::set(keys_, n, key);
    Encoding<V>::set(values_, n, value);
    store(count_, n + 1);
    return true;
  }

private:
  std::byte    *count_;
  std::byte    *keys_;
  std::byte    *values_;
  std::uint32_t capacity_;
};

template <class K, class V> class SortedMap<const K, const V> {
public:
  using Key   = typename Encoding<K>::Value;
  using Value = typename Encoding<V>::Value;

  SortedMap(std::size_t count, const std::byte *keys, const std::byte *values)
      : size_(count), keys_(keys), values_(values) {}

  std::size_t size() const { return size_; }
  Key         key(std::size_t i) const { return Encoding<K>::get(keys_, i); }
  Value       value(std::size_t i) const { return Encoding<V>::get(values_, i); }

  std::optional<Value> find(Key key) const {
    return detail::find<K, V>(keys_, values_, size_, key);
  }

private:
  std::size_t      size_;
  const std::byte *keys_;
  const std::byte *values_;
};

} // namespace zc::idl
