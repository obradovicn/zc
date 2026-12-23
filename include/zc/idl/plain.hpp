// The plain C representation, which zidl generates for every model, and the containers it uses.
//
// A model's struct has its fields in name order, each aligned to its size. A list and a map keep a count
// and room for their maximum, a text its length and its characters, an optional a flag and the value. All
// of them are trivially copyable and standard layout: a sample is one struct in one buffer, and means the
// same in every mapping. Counts come from the buffer, so every reading accessor bounds them by the
// capacity, and reads them once.
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string_view>
#include <type_traits>

#include "zc/direct/memory/checked_load.hpp"

namespace zc::idl {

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

// At most N items of T.
template <class T, std::uint32_t N> struct List {
  std::uint32_t count;
  T             items[N];

  static constexpr std::uint32_t capacity() { return N; }

  // The items the count names, at most N: the count is read once.
  Span<T> view() const {
    const std::uint32_t n = zc::direct::load_once(count);
    return Span<T>(items, n < N ? n : N);
  }

  // Sets the count; false, and nothing changed, above the capacity.
  bool resize(std::uint32_t n) {
    if (n > N)
      return false;
    count = n;
    return true;
  }
};

// At most N characters; not NUL-terminated.
template <std::uint32_t N> struct Text {
  std::uint32_t length;
  char          chars[N];

  static constexpr std::uint32_t capacity() { return N; }

  std::string_view view() const {
    const std::uint32_t n = zc::direct::load_once(length);
    return std::string_view(chars, n < N ? n : N);
  }

  // False, and nothing changed, when the text is longer than N.
  bool assign(std::string_view text) {
    if (text.size() > N)
      return false;
    std::memcpy(chars, text.data(), text.size());
    length = static_cast<std::uint32_t>(text.size());
    return true;
  }
};

// At most N entries, kept in ascending key order.
template <class K, class V, std::uint32_t N> struct Map {
  struct Entry {
    K key;
    V value;
  };
  std::uint32_t count;
  Entry         entries[N];

  static constexpr std::uint32_t capacity() { return N; }

  Span<Entry> view() const {
    const std::uint32_t n = zc::direct::load_once(count);
    return Span<Entry>(entries, n < N ? n : N);
  }

  void clear() { count = 0; }

  // Appends an entry. False, and nothing changed, when the map is full or the key is not above the last.
  bool insert(K key, V value) {
    if (count >= N || (count > 0 && !(entries[count - 1].key < key)))
      return false;
    entries[count] = Entry{key, value};
    ++count;
    return true;
  }

  // The value of `key`, by binary search over the entries.
  std::optional<V> find(K key) const {
    const Span<Entry> e  = view();
    std::size_t       lo = 0, hi = e.size();
    while (lo < hi) {
      const std::size_t mid = lo + (hi - lo) / 2;
      if (e[mid].key < key)
        lo = mid + 1;
      else
        hi = mid;
    }
    if (lo < e.size() && !(key < e[lo].key))
      return e[lo].value;
    return std::nullopt;
  }
};

// A value, or none.
template <class T> struct Optional {
  bool present;
  T    value;

  void set(T v) {
    value   = v;
    present = true;
  }
  void reset() { present = false; }

  // The flag is read as a byte: any byte other than 0 means present.
  std::optional<T> get() const {
    if (zc::direct::load_once(reinterpret_cast<const std::uint8_t &>(present)) == 0)
      return std::nullopt;
    return value;
  }
};

// True for the view classes zidl generates for a representation of its own; false for a plain C struct,
// which is its own view.
template <class View, class = void> struct IsAccessor : std::false_type {};
template <class View>
struct IsAccessor<View, std::void_t<decltype(View::kAccessor)>>
    : std::bool_constant<View::kAccessor> {};

// The byte of a bool in a sample, read once: the generated checks reject one that is not 0 or 1.
inline std::uint8_t byte_of(const bool &b) {
  return zc::direct::load_once(reinterpret_cast<const std::uint8_t &>(b));
}

} // namespace zc::idl
