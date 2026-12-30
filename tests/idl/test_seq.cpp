// The number of a sample in the typed layer: the same for every reader, however it takes samples, also when
// the sample comes from the history. The channel is written by hand, as zidl would write it.
#include <unistd.h>

#include <atomic>
#include <string>
#include <thread>

#include "testing.hpp"
#include "zc/idl/io.hpp"

using namespace std::chrono_literals;
namespace zd = zc::direct;

namespace {

struct Status {
  std::uint64_t number;
};

struct Channel {
  static constexpr unsigned           kSubscribers = 2;
  static constexpr unsigned           kGrant       = 8;
  static constexpr unsigned           kWorking     = 2; // one more for the history
  static constexpr std::uint16_t      kRing        = 8;
  static constexpr std::size_t        kBufferSize  = 64;
  static constexpr const char        *kName        = "/status";
  static constexpr std::uint64_t      kTypeId      = 7;
  static constexpr std::size_t        kSampleBytes = sizeof(Status);
  static constexpr bool               kCrc         = false;
  static constexpr unsigned           kHistory     = 3;
  static constexpr zc::idl::SlotByUid kSlotTable[] = {{0, 0}};
};

template <unsigned Slot, zc::idl::Take How> struct Setup {
  using Channel = ::Channel;

  static constexpr unsigned      kSlot              = Slot;
  static constexpr unsigned      kHold              = 1;
  static constexpr zd::Delivery  kDelivery          = zd::Delivery::kQueue;
  static constexpr bool          kWakeups           = true;
  static constexpr zd::Integrity kZeroCopyIntegrity = zd::Integrity::kQM;
  static constexpr auto          kTake              = How;
  static constexpr bool          kCheckCrc          = false;
  static constexpr std::uint64_t kMaxAgeNs          = 0;

  static constexpr std::size_t                    kHeaderBytes = sizeof(Status);
  static constexpr std::array<zc::idl::Region, 0> kRegions{};

  static zc::idl::Verdict check(const std::byte *, std::uint64_t) { return zc::idl::Verdict::kOk; }
};

template <zc::idl::Take How> void history_keeps_its_numbers(const char *name) {
  zc::idl::Options o;
  o.topic_prefix = "/seq_" + std::string(name) + std::to_string(::getpid());
  o.same_user    = true;
  zc::idl::Writer<Channel, Status> writer(o);
  std::atomic<std::uint64_t>       sent{0};
  std::atomic<unsigned>            joined{0}, wrong{0}, done{0};

  const auto send = [&] {
    auto loan    = writer.loan();
    loan->number = sent + 1;
    (void)writer.publish(std::move(loan));
    ++sent;
  };
  const auto read = [&](auto &reader, std::uint64_t first, std::uint64_t last) {
    for (std::uint64_t n = first; n <= last; ++n) {
      const auto s = reader.wait_for(2s);
      if (!s || s.seq() != n || s->number != n || s.skipped() != 0)
        ++wrong;
    }
    ++done;
  };

  std::thread early([&] {
    zc::idl::Reader<Setup<0, How>, Status> reader(o);
    ++joined;
    read(reader, 1, 6);
  });
  while (joined < 1 || writer.publisher().serving() != 1)
    writer.collect();
  while (sent < 5)
    send();

  std::thread late([&] {
    zc::idl::Reader<Setup<1, How>, Status> reader(o);
    ++joined;
    read(reader, 3, 6); // 3, 4 and 5 from the history, then 6
  });
  while (joined < 2 || writer.publisher().serving() != 3)
    writer.collect();
  writer.collect();
  send();
  while (done < 2)
    writer.collect();
  early.join();
  late.join();
  ZT_CHECK(wrong == 0 && writer.publisher().last_seq() == 6);
}

} // namespace

ZT_TEST(idl_seq_is_the_same_for_every_reader_in_place) {
  history_keeps_its_numbers<zc::idl::Take::kInPlace>("place");
}

ZT_TEST(idl_seq_is_the_same_for_every_reader_with_snapshots) {
  history_keeps_its_numbers<zc::idl::Take::kSnapshot>("snapshot");
}

ZT_TEST(idl_seq_is_the_same_for_every_reader_with_partial_snapshots) {
  history_keeps_its_numbers<zc::idl::Take::kPartialSnapshot>("partial");
}
