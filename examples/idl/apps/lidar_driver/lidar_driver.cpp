// lidar_driver: publishes the scans of the front lidar. What it publishes, and how each channel is laid out,
// comes from the deployment it is built for: zidl generates lidar_driver/io.hpp from apps/lidar_driver/io.lua
// and the deployment. The same source builds for two_apps and for l2.
//
//   lidar_driver [--prefix /name] [--same-user] [--scans n] [--period-ms ms]
//
// Synthetic scans stand in for the sensor: 128 lasers x 1024 azimuth steps, every ray to a flat ground.
#include <array>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <thread>

#include "lidar_driver/io.hpp"

namespace {

constexpr unsigned kLasers = 128;
constexpr unsigned kSteps  = 1024;
constexpr float    kMount  = 1.8f; // m above the ground

// Writes stamp, frame and points: a column per field of a point.
void assemble_scan(lidar_driver::ScanWriter &scan, std::uint64_t stamp_ns, unsigned turn) {
  scan.stamp(stamp_ns);
  scan.frame("lidar_front");

  auto points = scan.points();
  points.resize(kLasers * kSteps); // at most 131072: the model's maximum
  auto x         = points.position_x();
  auto y         = points.position_y();
  auto z         = points.position_z();
  auto intensity = points.intensity();
  auto ring      = points.ring();
  auto valid     = points.valid();
  for (unsigned laser = 0; laser < kLasers; ++laser) {
    const float distance = kMount / std::tan(0.4f - 0.003f * static_cast<float>(laser));
    for (unsigned step = 0; step < kSteps; ++step) {
      const std::size_t i       = std::size_t{laser} * kSteps + step;
      const float       azimuth = 6.2831853f * static_cast<float>(step) / kSteps;
      x[i]                      = distance * std::cos(azimuth);
      y[i]                      = distance * std::sin(azimuth);
      z[i]                      = -kMount;
      intensity[i]              = 0.5f + 0.25f * std::cos(azimuth);
      ring[i]                   = static_cast<std::uint8_t>(laser);
      valid[i]                  = (i + turn) % 17 != 0; // a few echoes are lost
    }
  }
}

// Reads ring and valid of the same scan, and writes blocked and quality.
void check_health(lidar_driver::ScanWriter &scan, bool self_test_done) {
  auto                          points = scan.points();
  const auto                    ring   = points.ring();
  const auto                    valid  = points.valid();
  std::array<unsigned, kLasers> lost{};
  for (std::size_t i = 0; i < points.size(); ++i)
    if (!valid[i])
      ++lost[ring[i]];

  auto     blocked = scan.blocked();
  unsigned echoes  = 0;
  blocked.clear(); // loan() does not clear a sample
  for (unsigned laser = 0; laser < kLasers; ++laser) {
    if (lost[laser] > 0)
      blocked.insert(static_cast<std::uint8_t>(laser), static_cast<float>(lost[laser]) / kSteps);
    echoes += kSteps - lost[laser];
  }
  scan.quality(self_test_done
                   ? std::optional<float>(static_cast<float>(echoes) / (kLasers * kSteps))
                   : std::nullopt);
}

} // namespace

int main(int argc, char **argv) {
  zc::idl::Options options;
  unsigned         scans  = 0; // 0: until stopped
  int              period = 100;
  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--prefix") == 0 && i + 1 < argc)
      options.topic_prefix = argv[++i]; // topics side by side, as in tests
    else if (std::strcmp(argv[i], "--same-user") == 0)
      options.same_user = true; // admit this user, whatever the deployment's uids
    else if (std::strcmp(argv[i], "--scans") == 0 && i + 1 < argc)
      scans = static_cast<unsigned>(std::atoi(argv[++i]));
    else if (std::strcmp(argv[i], "--period-ms") == 0 && i + 1 < argc)
      period = std::atoi(argv[++i]);
  }

  lidar_driver::Io io(
      options); // creates the topics, and admits the deployment's uids to their slots
  if (!io.ok()) {
    std::fprintf(stderr, "lidar_driver: %s\n", io.error().c_str());
    return 1;
  }

  for (unsigned turn = 0; scans == 0 || turn < scans; ++turn) {
    if (auto scan = io.scan_writer.loan()) { // one loan at a time: kWorking 1
      assemble_scan(*scan, zc::idl::monotonic_ns(), turn);
      check_health(*scan, turn >= 10); // now every field is written
      (void)io.scan_writer.publish(std::move(scan));
    }
    if (auto status = io.status_writer.loan()) { // unconnected in two_apps: no loan there
      status->mode        = perception::LidarStatus::Mode::kScanning;
      status->scans       = turn + 1;
      status->temperature = 41.5f;
      (void)io.status_writer.publish(std::move(status));
    }
    io.collect(); // serves joins between scans
    std::this_thread::sleep_for(std::chrono::milliseconds(period));
  }
  return 0;
}
