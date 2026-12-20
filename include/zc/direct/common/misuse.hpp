// API misuse: what the application did wrong, and how the library reacts.
// Misuse never corrupts state: the offending call is refused either way.
#pragma once

#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>

namespace zc::direct {

// What happens when the application breaks an API rule.
enum class OnMisuse : std::uint8_t {
  kTrap,  // print and abort: the default in debug builds
  kCount, // refuse the call and count it: the default in release builds
};

#ifdef NDEBUG
inline constexpr OnMisuse kDefaultOnMisuse = OnMisuse::kCount;
#else
inline constexpr OnMisuse kDefaultOnMisuse = OnMisuse::kTrap;
#endif

enum class Misuse : std::uint8_t {
  kNotALoan,          // publish()/cancel() of an empty or moved-from loan
  kForeignLoan,       // a loan of another publisher
  kInvalidSize,       // publish() with size 0 or larger than the buffer
  kWorkingExceeded,   // loan() while kWorking loans are already out
  kZeroCopyForbidden, // take() where only checked snapshots are allowed
  kCount_,
};

constexpr const char *to_string(Misuse m) {
  switch (m) {
  case Misuse::kNotALoan:
    return "publish or cancel of an empty loan";
  case Misuse::kForeignLoan:
    return "loan does not belong to this publisher";
  case Misuse::kInvalidSize:
    return "sample size is 0 or exceeds the buffer";
  case Misuse::kWorkingExceeded:
    return "more than kWorking loans held at once";
  case Misuse::kZeroCopyForbidden:
    return "zero-copy take from a publisher of lower integrity";
  case Misuse::kCount_:
    break;
  }
  return "?";
}

// Counts misuse per kind and applies the policy.
class MisuseLog {
public:
  explicit MisuseLog(OnMisuse policy = kDefaultOnMisuse) : policy_(policy) {}

  // Returns false so that callers can write `return log.report(...), result;`.
  bool report(Misuse m) {
    ++counts_[static_cast<std::size_t>(m)];
    ++total_;

    if (policy_ == OnMisuse::kTrap) {
      std::fprintf(stderr, "zc::direct: API misuse: %s\n", to_string(m));
      std::abort();
    }

    return false;
  }

  std::uint64_t total() const { return total_; }
  std::uint64_t count(Misuse m) const { return counts_[static_cast<std::size_t>(m)]; }
  OnMisuse      policy() const { return policy_; }

private:
  OnMisuse      policy_;
  std::uint64_t total_ = 0;

  std::array<std::uint64_t, static_cast<std::size_t>(Misuse::kCount_)> counts_{};
};

} // namespace zc::direct
