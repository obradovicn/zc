// The shared-memory layout is a contract between processes that may be built apart: it must not change by
// accident. These values were recorded before the structural refactoring of zc::direct; when one changes on
// purpose, bump kLayoutVersion and record the new values here.
#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

namespace {

template <class Cfg> struct Sizes {
  using L = Layout<Cfg>;

  std::uint64_t fingerprint = L::fingerprint();
  std::size_t   block       = sizeof(typename L::PublisherBlock);
  std::size_t   pool        = sizeof(typename L::Pool);
  std::size_t   subscriber  = sizeof(typename L::SubscriberBlock);
  std::size_t   mailbox     = sizeof(typename L::Mailbox);
};

} // namespace

ZT_TEST(layout_constants_and_sizes_of_a_small_topic_are_pinned) {
  const Sizes<Small> s;

  ZT_CHECK(kMagic == 0x5A445632 && kLayoutVersion == 2 && kTopicCapacity == 96);
  ZT_CHECK(s.fingerprint == 0xe645e958b23226d4ull);
  ZT_CHECK(s.block == 960 && s.pool == 384 && s.subscriber == 256 && s.mailbox == 128);
}

ZT_TEST(layout_constants_and_sizes_of_a_wide_topic_are_pinned) {
  const Sizes<Wide> s;

  ZT_CHECK(s.fingerprint == 0xa6e6fa1364fdc55aull);
  ZT_CHECK(s.block == 1536 && s.pool == 1472 && s.subscriber == 320 && s.mailbox == 128);
}

ZT_TEST(layout_status_and_offer_words_are_pinned) {
  ZT_CHECK(channel_status(3, ChannelPhase::kServing) == 0x300000002ull);
  ZT_CHECK(status_epoch(0x300000002ull) == 3);
  ZT_CHECK(pack_offer(3, 7) == 0x70003ull && offer_desc(0x70003ull) == 3 &&
           offer_seq(0x70003ull) == 7);
  ZT_CHECK(kLongGap == 0xFFFF);
}
