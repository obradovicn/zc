// Samples with pointers inside: lists of any length, and trees.
//
// A plain pointer means nothing in another process, because every process has the pool at an address of
// its own. An OffsetPtr says how far from the start of the sample its target is: the same for everyone.
//
//   struct Part  { float width; OffsetPtr<Part> children; };
//   struct Robot { std::uint64_t stamp; OffsetPtr<Part> parts; };
//
//   SampleWriter out(loan.data(), loan.capacity());
//   Robot       *robot = out.root<Robot>();
//   Part        *parts = robot ? out.make(robot->parts, 3) : nullptr; // room for 3, behind the robot
//   ...
//   if (out.ok()) pub.publish(std::move(loan), out.size());
//
//   SampleReader in(*sample);
//   if (const Robot *robot = in.root<Robot>())
//     for (const Part &p : in.view(robot->parts)) ...
//   if (!in.ok()) ...                                                 // the publisher is faulty
//
// Everything a sample points to must be in that same sample: other samples' buffers are used again.
//
// The reader trusts nothing it finds in a sample. Each offset and each count is read once and checked
// before it is used, and walk() does no more work than an honest sample of that size can need, whatever
// the publisher wrote. What the items contain is still up to the application to check.
//
// Threading: a SampleWriter or a SampleReader belongs to one thread.
#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

#include "zc/direct/memory/checked_load.hpp"
#include "zc/idl/plain.hpp"

namespace zc::idl {

// Points to `count` items of T in the same sample, or to nothing. SampleWriter sets it, SampleReader
// follows it. Copying one gives a second pointer to the same items; within one sample only.
template <class T> struct OffsetPtr {
  std::uint32_t offset = 0; // in bytes, from the start of the sample; 0: points to nothing
  std::uint32_t count  = 0;
};

namespace detail {
template <class T> constexpr void check_sample_type() {
  static_assert(std::is_trivially_copyable_v<T> && std::is_standard_layout_v<T>,
                "no std::string, no std::vector: their data is not in the sample. Use Text, List or "
                "OffsetPtr (and no plain pointers: the compiler can not see those)");
}
} // namespace detail

// Builds a sample from front to back in memory it is given; an empty loan is memory without room. What
// does not fit is not made, and ok() is then false for good, so one look at the end is enough.
class SampleWriter {
public:
  SampleWriter(void *data, std::size_t capacity)
      : data_(static_cast<std::uint8_t *>(data)),
        capacity_(data == nullptr ? 0 : capacity < kMax ? capacity : std::size_t{kMax}) {}

  SampleWriter(const SampleWriter &)            = delete;
  SampleWriter &operator=(const SampleWriter &) = delete;

  // The object at the start of the sample, where the reader begins. Make it first, and only once.
  template <class T> T *root() {
    if (used_ != 0)
      return fail<T>();
    std::uint32_t offset;
    return place<T>(1, offset);
  }

  // Room for `count` items behind what is there already; `p` points to them. nullptr, and `p` points to
  // nothing, when they do not fit or when count is 0. The items are as `new T` leaves them: OffsetPtrs
  // point to nothing, but numbers have whatever was in the buffer, so set them all.
  template <class T> T *make(OffsetPtr<T> &p, std::size_t count = 1) {
    p = {};
    if (count == 0)
      return nullptr;
    if (used_ == 0) // offset 0 is the root's, and means nothing in a pointer
      return fail<T>();
    std::uint32_t offset;
    T *const      items = place<T>(count, offset);
    if (items != nullptr)
      p = {offset, static_cast<std::uint32_t>(count)};
    return items;
  }

  bool          ok() const { return ok_; }
  std::uint32_t size() const { return static_cast<std::uint32_t>(used_); } // the bytes to publish

private:
  static constexpr std::uint32_t kMax = std::numeric_limits<std::uint32_t>::max();

  template <class T> T *fail() {
    ok_ = false;
    return nullptr;
  }

  template <class T> T *place(std::size_t count, std::uint32_t &offset) {
    detail::check_sample_type<T>();
    const std::size_t past = reinterpret_cast<std::uintptr_t>(data_ + used_) % alignof(T);
    const std::size_t gap  = past == 0 ? 0 : alignof(T) - past;
    const std::size_t left = capacity_ - used_;
    if (gap > left || count > (left - gap) / sizeof(T))
      return fail<T>();

    offset = static_cast<std::uint32_t>(used_ + gap);
    used_  = offset + count * sizeof(T);
    T *const items = reinterpret_cast<T *>(data_ + offset);
    std::uninitialized_default_construct_n(items, count);
    return std::launder(items);
  }

  std::uint8_t *data_;
  std::size_t   capacity_;
  std::size_t   used_ = 0;
  bool          ok_   = true;
};

// Reads a sample in place. What it hands out is valid as long as the sample.
class SampleReader {
public:
  SampleReader(const void *data, std::size_t size)
      : data_(static_cast<const std::uint8_t *>(data)), size_(data == nullptr ? 0 : size) {}

  template <class Sample, class = decltype(std::declval<const Sample &>().size())>
  explicit SampleReader(const Sample &s) : SampleReader(s.data(), s.size()) {}

  SampleReader(const SampleReader &)            = delete;
  SampleReader &operator=(const SampleReader &) = delete;

  // The object at the start; nullptr when the sample is too short for it.
  template <class T> const T *root() { return at<T>(0, 1); }

  // The items `p` points to. None when it points to nothing, and also when it does not point to whole
  // items inside the sample; ok() is then false.
  template <class T> Span<T> view(const OffsetPtr<T> &p) {
    const OffsetPtr<T> own = zc::direct::load_once(p); // check and use the same values
    if (own.offset == 0 && own.count == 0)
      return {};
    const T *items = own.offset != 0 ? at<T>(own.offset, own.count) : broken<T>();
    return items != nullptr ? Span<T>(items, own.count) : Span<T>();
  }

  // The first item `p` points to, or nullptr.
  template <class T> const T *get(const OffsetPtr<T> &p) {
    const Span<T> items = view(p);
    return items.empty() ? nullptr : items.data();
  }

  // Calls visit(node, depth) for every node of a tree, a parent before its children: the nodes `first`
  // points to, then through the member `children` of each. Returns ok().
  //
  // A faulty publisher can make a tree that never ends, and a limit on the depth is not enough: when
  // three children all lead back to the start, every level is three times the work. So the walk gives
  // up, and ok() is false, when there are more nodes than fit in the sample, or more than kDepth levels.
  // It does not call itself, so the stack is safe too. Some nodes were visited by then: drop what you
  // made of them.
  //
  // A node that two parents share is visited twice, and counts twice.
  template <unsigned kDepth = 32, class T, class Visit>
  bool walk(const OffsetPtr<T> &first, OffsetPtr<T> T::*children, Visit &&visit) {
    static_assert(kDepth > 0);
    struct Level {
      Span<T>     nodes;
      std::size_t next = 0;
    };
    Level       levels[kDepth];
    unsigned    depth = 0;
    std::size_t left  = size_ / sizeof(T);

    levels[0].nodes = view(first);
    while (ok_) {
      Level &level = levels[depth];
      if (level.next == level.nodes.size()) {
        if (depth == 0)
          break;
        --depth;
        continue;
      }
      if (left == 0) {
        ok_ = false;
        break;
      }
      --left;

      const T &node = level.nodes[level.next++];
      visit(node, depth);
      const Span<T> below = view(node.*children);
      if (below.empty())
        continue;
      if (depth + 1 == kDepth) {
        ok_ = false;
        break;
      }
      levels[++depth] = Level{below, 0};
    }
    return ok_;
  }

  // False once anything led out of the sample: the publisher is faulty, and the sample is not to be
  // used.
  bool ok() const { return ok_; }

private:
  template <class T> const T *broken() {
    ok_ = false;
    return nullptr;
  }

  template <class T> const T *at(std::size_t offset, std::size_t count) {
    detail::check_sample_type<T>();
    if (offset > size_ || count > (size_ - offset) / sizeof(T))
      return broken<T>();
    const std::uint8_t *const p = data_ + offset;
    if (reinterpret_cast<std::uintptr_t>(p) % alignof(T) != 0)
      return broken<T>();
    return std::launder(reinterpret_cast<const T *>(p));
  }

  const std::uint8_t *data_;
  std::size_t         size_;
  bool                ok_ = true;
};

} // namespace zc::idl
