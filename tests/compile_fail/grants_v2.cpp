// Must not compile. ZC_CASE picks what is wrong with the grants (kGrants, include_v2/).
#include "zc/direct/direct.hpp"

namespace {

struct Camera {
  static constexpr unsigned kSubscribers = 3;
  static constexpr unsigned kWorking     = 1;
#if ZC_CASE == 1 // 2 + 2 + 8 + 1 = 13 buffers are needed
  static constexpr unsigned kGrants[] = {2, 2, 8};
  static constexpr unsigned kPool     = 12;
#elif ZC_CASE == 2 // one is missing
  static constexpr unsigned kGrants[] = {2, 8};
#elif ZC_CASE == 3 // which one counts?
  static constexpr unsigned kGrants[] = {2, 2, 8};
  static constexpr unsigned kGrant    = 2;
#elif ZC_CASE == 4 // slot 1 could never get a sample
  static constexpr unsigned kGrants[] = {2, 0, 8};
#elif ZC_CASE == 5 // slot 0 could not hold the history
  static constexpr unsigned kGrants[] = {2, 2, 8};
  static constexpr unsigned kKeepLast = 3;
  static constexpr unsigned kPool     = 16;
#else // correct: this one compiles
  static constexpr unsigned kGrants[] = {2, 2, 8};
#endif
  static constexpr std::uint16_t kRing       = 8;
  static constexpr std::size_t   kBufferSize = 64;
};

} // namespace

int main() {
  zc::direct::LocalDomain<Camera> domain("/refused");
  auto                            publisher = domain.publisher();
  return publisher.ok() ? 0 : 1;
}
