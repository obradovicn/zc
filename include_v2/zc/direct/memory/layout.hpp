// The shared-memory objects of one direct topic.
//
//   object            written by                     mapped read-only by
//   PublisherBlock    the publisher                  every subscriber
//   Pool              the publisher                  every subscriber
//   SubscriberBlock   one subscriber incarnation     the publisher
//   Mailbox           the publisher and the subscriber of one slot
//                     (latest delivery hands samples over here)
//
// A subscriber can therefore write nothing that another subscriber reads, and
// nothing the publisher trusts without checking it against its own records.
// No object contains a pointer: descriptors carry offsets into the Pool, so
// every party may map every object at a different address.
//
// This is v2: it takes the place of include/zc/direct/memory/layout.hpp when include_v2/ comes before include/
// on the include path. The only difference: with a grant for each slot (kGrants, see config/traits.hpp) the
// fingerprint covers all of them. The objects themselves are the same.
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>

#include "zc/core/split_ring_layout.hpp"
#include "zc/direct/common/hash.hpp"
#include "zc/direct/config/topic_name.hpp"
#include "zc/direct/config/traits.hpp"
#include "zc/direct/memory/checked_load.hpp"
#include "zc/direct/memory/words.hpp"

namespace zc::direct {

template <class Cfg> struct Layout {
  using Tr                             = Traits<Cfg>;
  static constexpr std::uint16_t kRing = Tr::kRing;

  // First bytes of every object: lets a party check a mapping before it reads
  // anything else from it.
  struct alignas(kCacheLine) Tag {
    std::uint32_t magic;
    std::uint32_t kind;
    std::uint32_t version;
    std::uint32_t reserved;
    std::uint64_t fingerprint;
    std::uint64_t bytes;
  };

  // ---- PublisherBlock: written by the publisher only
  // --------------------------

  // TODO: explain what every element in this structure means and give examples
  struct Header {
    alignas(kCacheLine) std::atomic<std::uint32_t> state; // BlockState
    std::atomic<std::uint32_t> incarnation;               // bumped by every Publisher on it

    std::uint32_t integrity; // Integrity of the publisher
    std::uint32_t reserved;

    std::uint64_t type_id; // what the samples are; 0: untyped
    char          topic[kTopicCapacity];
  };

  struct Slot {
    // Lifecycle, slot_status(): rarely written, read by the subscriber
    // when it finds nothing. A join quotes the epoch.
    alignas(kCacheLine) std::atomic<std::uint64_t> status;

    // Futex word: bumped to wake the subscriber when it sleeps in wait_for().
    alignas(kCacheLine) std::atomic<std::uint32_t> wake;

    // Counters: written when a sample is lost, read by the subscriber on
    // demand.
    alignas(kCacheLine) std::atomic<std::uint64_t> dropped; // grant was full
    std::atomic<std::uint64_t> superseded;                  // latest: replaced before taken

    // Data path. A descriptor's tag is the gap before its sample (kLongGap:
    // read the slot's count from seq).
    alignas(kCacheLine) virtio::Desc desc[kRing];
    alignas(kCacheLine) virtio::Avail<kRing> avail;
    alignas(kCacheLine) std::uint64_t seq[kRing]; // only behind a kLongGap tag
  };

  struct PublisherBlock {
    Tag    tag;
    Header header;
    Slot   slots[Tr::kSubscribers];

    // The number of the sample in each buffer: the same for every subscriber. Written
    // before the buffer is handed out, and only read by those who hold it.
    alignas(kCacheLine) std::uint64_t seq[Tr::kPool];
  };

  // ---- Pool: written by the publisher only
  // -------------------------------------

  struct alignas(Tr::kBufferAlign) Buffer {
    std::uint8_t bytes[Tr::kBufferSize];
  };

  struct Pool {
    alignas(Tr::kBufferAlign) Tag tag;
    Buffer buffers[Tr::kPool];
  };

  // ---- SubscriberBlock: written by one subscriber incarnation only
  // ---------------

  struct SubscriberBlock {
    Tag tag;

    alignas(kCacheLine) std::atomic<std::uint32_t> join_epoch; // 0: not joined
    std::atomic<std::uint32_t> leave_epoch;                    // the epoch it left gracefully
    std::atomic<std::uint32_t> delivery;                       // Delivery it asked for
    std::atomic<std::uint32_t> wakeups;                        // 1: it may sleep in wait_for()

    alignas(kCacheLine) std::atomic<std::uint32_t> sleeping; // 1 while it may block

    alignas(kCacheLine) virtio::Used<kRing> used;
  };

  // ---- Mailbox: shared by the publisher and the subscriber of one slot
  // --------

  struct Mailbox {
    Tag tag;
    alignas(kCacheLine) std::atomic<std::uint64_t> offer; // latest delivery: the offered sample
  };

  // Changes whenever anything changes that two parties must agree on.
  static constexpr std::uint64_t fingerprint() {
    std::uint64_t h = fnv1a64("zc::direct");

    for (std::uint64_t v :
         {std::uint64_t{kLayoutVersion}, std::uint64_t{Tr::kSubscribers}, std::uint64_t{Tr::kGrant},
          std::uint64_t{Tr::kWorking}, std::uint64_t{kRing}, std::uint64_t{Tr::kBufferSize},
          std::uint64_t{Tr::kPool}, std::uint64_t{Tr::kBufferAlign}, std::uint64_t{kCacheLine},
          std::uint64_t{sizeof(PublisherBlock)}, std::uint64_t{sizeof(Pool)},
          std::uint64_t{sizeof(SubscriberBlock)}, std::uint64_t{sizeof(Mailbox)}})
      h = fnv1a64_mix(h, v);

    // {2, 2, 8} and {2, 8, 2} have the same sizes, but not the same meaning.
    if constexpr (Tr::kGrantPerSlot)
      for (unsigned c = 0; c < Tr::kSubscribers; ++c)
        h = fnv1a64_mix(h, std::uint64_t{Tr::grant(c)});

    return h;
  }

  template <class Object> static constexpr ObjectKind kind_of() {
    if constexpr (std::is_same_v<Object, PublisherBlock>)
      return ObjectKind::kPublisherBlock;
    else if constexpr (std::is_same_v<Object, Pool>)
      return ObjectKind::kPool;
    else if constexpr (std::is_same_v<Object, SubscriberBlock>)
      return ObjectKind::kSubscriberBlock;
    else
      return ObjectKind::kMailbox;
  }

  // Constructs an object in zeroed memory of at least sizeof(Object) bytes,
  // suitably aligned, and stamps its tag.
  template <class Object> static Object *construct(void *memory) {
    auto *object = new (memory) Object();
    stamp(object->tag, kind_of<Object>(), sizeof(Object));
    return object;
  }

  static void stamp(Tag &tag, ObjectKind kind, std::size_t bytes) {
    tag.magic       = kMagic;
    tag.kind        = static_cast<std::uint32_t>(kind);
    tag.version     = kLayoutVersion;
    tag.reserved    = 0;
    tag.fingerprint = fingerprint();
    tag.bytes       = bytes;
  }

  // True when `object` (possibly written by another party) is what we expect.
  template <class Object> static bool check(const Object &object) {
    const Tag t = load_once(object.tag);
    return t.magic == kMagic && t.kind == static_cast<std::uint32_t>(kind_of<Object>()) &&
           t.version == kLayoutVersion && t.fingerprint == fingerprint() &&
           t.bytes == sizeof(Object);
  }

  // Position of buffer `id` in a descriptor: an offset, the same in every
  // mapping.
  static constexpr std::uint64_t offset_of(std::uint32_t id) {
    return std::uint64_t{id} * sizeof(Buffer);
  }

  // The buffer a descriptor names, or kNone when it does not name a whole one.
  static constexpr std::uint32_t buffer_of(std::uint64_t addr, std::uint32_t len) {
    if (addr % sizeof(Buffer) != 0 || addr / sizeof(Buffer) >= Tr::kPool || len == 0 ||
        len > Tr::kBufferSize)
      return kNone;
    return static_cast<std::uint32_t>(addr / sizeof(Buffer));
  }

  static_assert(sizeof(Buffer) == Tr::kBufferSize);
  static_assert(std::atomic<std::uint32_t>::is_always_lock_free &&
                    std::atomic<std::uint64_t>::is_always_lock_free,
                "shared counters must be lock free");
  static_assert(sizeof(std::atomic<std::uint32_t>) == sizeof(std::uint32_t),
                "the wake word is used as a futex");
};

} // namespace zc::direct
