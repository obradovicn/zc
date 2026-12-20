// Use case: bring your own shared memory, and your own rendezvous.
//
// LocalDomain and TopicServer are built from public parts, and so can a rendezvous of your own: for
// memory the platform shares in its own way (a hypervisor region, a static carve-out, ...).
// Construct the four objects with Layout, wire the Publisher and the Subscriber to them, and hand
// subscriber incarnations to the publisher through the Rendezvous interface, from its own thread.
// Between parties that do not trust each other, the subscriber must get the publisher's block and
// pool read-only, and only its own block and the mailbox writable.
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#include "zc/direct/direct.hpp"

namespace zd = zc::direct;

struct Cfg {
  static constexpr unsigned      kSubscribers = 1;
  static constexpr unsigned      kGrant       = 2;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 2;
  static constexpr std::size_t   kBufferSize  = 64;
};
using L = zd::Layout<Cfg>; // the shared objects of a topic with this Config

// Zeroed, page-aligned memory for one object; here from the heap.
class Region {
public:
  explicit Region(std::size_t bytes)
      : bytes_((bytes + 4095) / 4096 * 4096), data_(std::aligned_alloc(4096, bytes_)) {
    std::memset(data_, 0, bytes_);
  }
  ~Region() { std::free(data_); }
  Region(const Region &)            = delete;
  Region &operator=(const Region &) = delete;

  void *get() const { return data_; }

private:
  std::size_t bytes_;
  void       *data_;
};

// Hands one waiting subscriber incarnation to the publisher; called from the publisher's thread.
class Handover final : public zd::Rendezvous<Cfg> {
public:
  void offer(unsigned slot, const L::SubscriberBlock *own, L::Mailbox *mailbox) {
    slot_    = slot;
    own_     = own;
    mailbox_ = mailbox;
    waiting_ = true;
  }

  const std::atomic<std::uint32_t> &epoch() const { return epoch_; }

  bool pending() const override { return waiting_; } // cheap: asked on every collect()

  void serve(zd::Publisher<Cfg> &pub) override {
    waiting_ = false;
    epoch_.store(pub.attach(slot_, own_, mailbox_)); // 0 when the slot or an object is refused
  }

private:
  bool                       waiting_ = false;
  unsigned                   slot_    = 0;
  const L::SubscriberBlock  *own_     = nullptr;
  L::Mailbox                *mailbox_ = nullptr;
  std::atomic<std::uint32_t> epoch_{0};
};

int main() {
  Region block_memory(sizeof(L::PublisherBlock)), pool_memory(sizeof(L::Pool));
  Region own_memory(sizeof(L::SubscriberBlock)), mailbox_memory(sizeof(L::Mailbox));

  auto *block   = L::construct<L::PublisherBlock>(block_memory.get()); // stamps each object's tag
  auto *pool    = L::construct<L::Pool>(pool_memory.get());
  auto *own     = L::construct<L::SubscriberBlock>(own_memory.get());
  auto *mailbox = L::construct<L::Mailbox>(mailbox_memory.get());

  Handover                    handover;
  zd::Publisher<Cfg>::Options pub_options;
  pub_options.topic      = "/demo/custom";
  pub_options.rendezvous = &handover;
  zd::Publisher<Cfg> pub({block, pool}, pub_options);

  handover.offer(0, own, mailbox);

  zd::Subscriber<Cfg>::Wiring wiring;
  wiring.block        = block;
  wiring.pool         = pool;
  wiring.own          = own;
  wiring.mailbox      = mailbox;
  wiring.slot         = 0;
  wiring.epoch_source = &handover.epoch(); // the epoch arrives once the publisher attached us
  zd::Subscriber<Cfg> sub(wiring);

  while (sub.state() != zd::SubscriberState::kServing) {
    pub.collect(); // calls handover.serve(pub) while pending()
    sub.refresh();
  }

  auto loan = pub.loan();
  std::strcpy(reinterpret_cast<char *>(loan.data()), "hello");
  (void)pub.publish(std::move(loan), 6);

  auto sample = sub.take();
  std::printf("slot 0, epoch %u: '%s'\n", sub.epoch(),
              sample ? reinterpret_cast<const char *>(sample->data()) : "");
  return sample && std::strcmp(reinterpret_cast<const char *>(sample->data()), "hello") == 0 ? 0
                                                                                             : 1;
}
