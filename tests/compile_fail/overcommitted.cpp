// Must not compile: 3 subscribers pinning 4 buffers each and 2 working loans need
// 3 x 4 + 2 = 14 buffers, the configuration has 10, and it does not opt into
// overcommit.
#include "zc/direct/direct.hpp"

namespace {

struct Overcommitted {
  static constexpr unsigned      kSubscribers = 3;
  static constexpr unsigned      kGrant       = 4;
  static constexpr unsigned      kWorking     = 2;
  static constexpr std::uint16_t kRing        = 4;
  static constexpr std::size_t   kBufferSize  = 64;
  static constexpr unsigned      kPool        = 10;
};

} // namespace

int main() {
  zc::direct::Traits<Overcommitted> traits;
  (void)traits;
}
