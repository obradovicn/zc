// Topic names.
//
//   /<segment>/<segment>[/<segment>...]   2 to 8 segments
//   segment    [a-z][a-z0-9_]*, at most 32 characters
//   total      at most 95 characters (kTopicCapacity with the NUL)
//   reserved   "/zc/..." belongs to the library
//
// Examples: /chassis/wheel_speed, /perception/camera/front/image.
// A name says what the data is about and where it comes from. It does not
// carry a version: the type id travels with the topic and a subscriber of
// another type is refused, so an incompatible change is a new type id, not a
// new name.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace zc::direct {

inline constexpr std::size_t kTopicCapacity = 96; // bytes, NUL included

enum class TopicNameError : std::uint8_t {
  kOk,
  kEmpty,
  kNotAbsolute,     // does not start with '/'
  kTooLong,         // more than kTopicCapacity - 1 characters
  kEmptySegment,    // "//" or a trailing '/'
  kBadFirstChar,    // a segment must start with a lowercase letter
  kBadChar,         // only [a-z0-9_] inside a segment
  kSegmentTooLong,  // more than 32 characters
  kTooFewSegments,  // fewer than 2
  kTooManySegments, // more than 8
  kReserved,        // "/zc/..." is the library's
};

constexpr const char *to_string(TopicNameError e) {
  switch (e) {
  case TopicNameError::kOk:
    return "ok";
  case TopicNameError::kEmpty:
    return "empty";
  case TopicNameError::kNotAbsolute:
    return "must start with '/'";
  case TopicNameError::kTooLong:
    return "longer than 95 characters";
  case TopicNameError::kEmptySegment:
    return "empty segment";
  case TopicNameError::kBadFirstChar:
    return "a segment must start with a lowercase letter";
  case TopicNameError::kBadChar:
    return "only lowercase letters, digits and '_' are allowed";
  case TopicNameError::kSegmentTooLong:
    return "segment longer than 32 characters";
  case TopicNameError::kTooFewSegments:
    return "fewer than 2 segments";
  case TopicNameError::kTooManySegments:
    return "more than 8 segments";
  case TopicNameError::kReserved:
    return "the /zc/ prefix is reserved";
  }
  return "?";
}

struct TopicNameCheck {
  TopicNameError error    = TopicNameError::kOk;
  std::size_t    position = 0; // where the problem is

  constexpr explicit operator bool() const { return error == TopicNameError::kOk; }
};

inline constexpr std::size_t kMaxSegments      = 8;
inline constexpr std::size_t kMaxSegmentLength = 32;

constexpr TopicNameCheck check_topic_name(std::string_view name) {
  using E = TopicNameError;

  if (name.empty())
    return {E::kEmpty, 0};
  if (name[0] != '/')
    return {E::kNotAbsolute, 0};
  if (name.size() > kTopicCapacity - 1)
    return {E::kTooLong, kTopicCapacity - 1};
  if (name.size() >= 4 && name.substr(0, 4) == "/zc/")
    return {E::kReserved, 1};

  std::size_t segments = 0;
  std::size_t i        = 1;
  for (;;) {
    const std::size_t start = i;
    while (i < name.size() && name[i] != '/')
      ++i;

    const std::size_t length = i - start;
    if (length == 0)
      return {E::kEmptySegment, start};
    if (length > kMaxSegmentLength)
      return {E::kSegmentTooLong, start};
    if (!(name[start] >= 'a' && name[start] <= 'z'))
      return {E::kBadFirstChar, start};

    for (std::size_t k = start + 1; k < i; ++k) {
      const char c = name[k];
      if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'))
        return {E::kBadChar, k};
    }

    if (++segments > kMaxSegments)
      return {E::kTooManySegments, start};
    if (i == name.size())
      break;
    ++i; // skip '/'
  }

  if (segments < 2)
    return {E::kTooFewSegments, 0};
  return {};
}

constexpr bool is_valid_topic_name(std::string_view name) {
  return static_cast<bool>(check_topic_name(name));
}

} // namespace zc::direct
