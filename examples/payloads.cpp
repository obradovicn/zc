// What a sample can carry: a C++ struct, a camera image, a serialized message.
// To zc::direct every sample is a run of bytes, at most kBufferSize of them. What
// the bytes mean is up to the application; type_id keeps strangers apart.
//
//   g++ -std=c++17 -O2 -Iinclude examples/payloads.cpp -o payloads -pthread
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <new>
#include <optional>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>

#include "zc/direct/direct.hpp"

namespace {

namespace zd = zc::direct;
using namespace std::chrono_literals;

// Your own numbers, one per meaning of the bytes. A subscriber that asks for
// another one is refused.
constexpr std::uint64_t kWheelSpeedV1 = 1;
constexpr std::uint64_t kImageV1      = 2;
constexpr std::uint64_t kJsonV1       = 3;

// ---- a C++ struct: built and read in place

struct WheelSpeed {
  std::uint64_t stamp_ns;
  double        speed[4];
};

// `fill` gets a T whose fields are not set yet: the buffer has been used before.
template <class T, class Pub, class Fill> bool send(Pub &pub, Fill &&fill) {
  static_assert(std::is_trivially_copyable_v<T> && std::is_standard_layout_v<T>,
                "no std::string, no std::vector: their data is elsewhere");
  static_assert(sizeof(T) <= Pub::Loan::capacity());

  auto loan = pub.loan();
  if (!loan)
    return false;
  fill(*new (loan.data()) T);
  return bool(pub.publish(std::move(loan), sizeof(T)));
}

template <class T, class Sample> const T *as(const Sample &s) {
  return s.size() == sizeof(T) ? std::launder(reinterpret_cast<const T *>(s.data())) : nullptr;
}

// ---- a camera image: a small header, then the pixels, in one buffer

struct ImageHeader {
  std::uint64_t stamp_ns;
  std::uint32_t width, height;
  std::uint32_t stride; // bytes from one row to the next
};
constexpr std::size_t kPixels = 64; // where they start: a cache line, good for SIMD

struct CameraCfg {
  static constexpr unsigned      kSubscribers = 2;
  static constexpr unsigned      kGrant       = 2;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 2;
  static constexpr std::size_t   kBufferSize  = kPixels + 1920 * 1080 * 3; // the largest image
};

// Stands for a driver that writes into memory it is given.
struct Camera {
  std::uint32_t width, height;
  void          read_into(std::uint8_t *pixels, std::size_t bytes) const {
    std::memset(pixels, 0x7F, bytes);
  }
};

template <class Pub> bool send_image(Pub &pub, const Camera &camera, std::uint64_t stamp_ns) {
  const ImageHeader h{stamp_ns, camera.width, camera.height, camera.width * 3};
  const std::size_t bytes = std::size_t{h.stride} * h.height;
  if (bytes > Pub::Loan::capacity() - kPixels)
    return false;

  auto loan = pub.loan();
  if (!loan)
    return false;
  std::memcpy(loan.data(), &h, sizeof h);
  camera.read_into(loan.data() + kPixels, bytes); // straight into shared memory
  return bool(pub.publish(std::move(loan), static_cast<std::uint32_t>(kPixels + bytes)));
}

struct Image {
  ImageHeader         header;
  const std::uint8_t *pixels; // in shared memory: valid as long as the sample
};

template <class Sample> std::optional<Image> image_in(const Sample &s) {
  if (s.size() < kPixels)
    return std::nullopt;

  ImageHeader h;
  std::memcpy(&h, s.data(), sizeof h); // our own copy: check it, then use it
  if (h.stride < std::uint64_t{h.width} * 3 ||
      std::uint64_t{h.stride} * h.height > s.size() - kPixels)
    return std::nullopt;
  return Image{h, s.data() + kPixels};
}

// ---- a serialized message: any length up to the buffer

struct MessageCfg {
  static constexpr unsigned      kSubscribers = 2;
  static constexpr unsigned      kGrant       = 8;
  static constexpr unsigned      kWorking     = 1;
  static constexpr std::uint16_t kRing        = 8;
  static constexpr std::size_t   kBufferSize  = 4096; // the longest message
};

// JSON here; any serializer will do that can write into memory it is given.
template <class Pub> bool send_json(Pub &pub, const char *name, double speed) {
  auto loan = pub.loan();
  if (!loan)
    return false;

  const int n = std::snprintf(reinterpret_cast<char *>(loan.data()), loan.capacity(),
                              R"({"name":"%s","speed":%.1f})", name, speed);
  if (n <= 0 || static_cast<std::size_t>(n) >= loan.capacity())
    return false; // too long: the loan goes back by itself
  return bool(pub.publish(std::move(loan), static_cast<std::uint32_t>(n)));
}

template <class Sample> std::string_view text_in(const Sample &s) {
  return {reinterpret_cast<const char *>(s.data()), s.size()}; // exactly what was sent
}

// Runs `read` on each of `count` samples in a thread of its own, while `write(i)` sends them.
template <class Cfg, class Read, class Write>
bool exchange(const char *topic, std::uint64_t type_id, unsigned count, Read &&read, Write &&write) {
  zd::LocalDomain<Cfg> domain(topic, type_id);
  auto                 pub = domain.publisher();
  unsigned             ok  = 0;

  std::thread reader([&] {
    auto sub = domain.subscribe({zd::Delivery::kQueue, /*wakeups=*/true});
    for (unsigned got = 0; got < count && sub.wait_for(2s);)
      if (auto s = sub.take()) {
        ++got;
        ok += read(*s);
      }
  });

  while (pub.serving() == 0)
    pub.collect();
  unsigned sent = 0;
  for (unsigned i = 0; i < count; ++i)
    sent += write(pub, i);
  reader.join();
  return sent == count && ok == count;
}

} // namespace

int main() {
  const bool wheels = exchange<MessageCfg>(
      "/demo/wheels", kWheelSpeedV1, 1,
      [](const auto &s) {
        const WheelSpeed *w = as<WheelSpeed>(s);
        if (w != nullptr)
          std::printf("struct: wheel 3 at %.1f m/s, %u bytes\n", w->speed[3], s.size());
        return w != nullptr;
      },
      [](auto &pub, unsigned) {
        return send<WheelSpeed>(pub, [](WheelSpeed &w) {
          w.stamp_ns = 42;
          for (double &v : w.speed)
            v = 13.5;
        });
      });

  const Camera cameras[] = {{1920, 1080}, {640, 480}}; // one topic, images of two sizes
  const bool   images    = exchange<CameraCfg>(
      "/demo/camera", kImageV1, 2,
      [](const auto &s) {
        const auto image = image_in(s);
        if (image)
          std::printf("image: %u x %u, first pixel %u, %u bytes\n", image->header.width,
                           image->header.height, image->pixels[0], s.size());
        return image.has_value();
      },
      [&](auto &pub, unsigned i) { return send_image(pub, cameras[i], i); });

  const bool messages = exchange<MessageCfg>(
      "/demo/json", kJsonV1, 2,
      [](const auto &s) {
        const std::string_view text = text_in(s);
        std::printf("message: %.*s, %u bytes\n", static_cast<int>(text.size()), text.data(),
                    s.size());
        return !text.empty();
      },
      [](auto &pub, unsigned i) { return send_json(pub, i == 0 ? "front" : "rear left", 13.5); });

  std::printf("%s\n", wheels && images && messages ? "ok" : "FAILED");
  return wheels && images && messages ? 0 : 1;
}
