// Use case: a reader that copies only what it reads.
//
// A cloud checker developed to ASIL B reads the clouds of a QM writer (deployment partial_snapshot,
// examples/mvp/idl). It may not read a QM buffer in place, so it reads a copy. Its io.lua states what it
// reads, the stamp and the height of each point, and the channel lays PointCloud out as columns
// (idl/demo_columns.lua). So zidl makes its Reader copy the header and the one column of heights, not the
// whole cloud: as many heights as the copied header counts. The Reader then gives the buffer back and checks
// the copy; the application sees only the checked copy.
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

#include "cloud_checker/io.hpp"
#include "cloud_writer/io.hpp"

using namespace std::chrono_literals;

namespace {

constexpr std::size_t kPoints = 1000;

using Setup = cloud_checker::HeightsSetup;
static_assert(Setup::kTake == zc::idl::Take::kPartialSnapshot,
              "B reads QM: a copy of what it reads");
static_assert(Setup::kRegions.size() == 1, "one column: points[].z");

// What one take copies: the header, then the heights that the copied header counts.
constexpr std::size_t copied(std::size_t points) {
  return Setup::kHeaderBytes + points * Setup::kRegions[0].bits / 8;
}

int check_heights(const zc::idl::Options &options) {
  cloud_checker::Io io(options);
  auto              cloud = io.heights.wait_for(2s); // copied, then checked: every height in range
  if (!cloud)
    return 1;

  const auto z      = cloud->points().z(); // the heights of the copy, as many as its header counts
  float      lowest = z.size() > 0 ? z[0] : 0.f;
  for (std::size_t i = 1; i < z.size(); ++i)
    lowest = z[i] < lowest ? z[i] : lowest;

  const std::size_t whole = Setup::Channel::kSampleBytes;
  std::printf("%zu points, the lowest at %.2f m; copied %zu of %zu bytes, at most %zu (%zu%%)\n",
              z.size(), static_cast<double>(lowest), copied(z.size()), whole, copied(4096),
              copied(4096) * 100 / whole);
  return z.size() == kPoints && lowest == -2.4f ? 0 : 1;
}

int write_cloud(const zc::idl::Options &options) {
  cloud_writer::Io io(options);
  for (int i = 0; i < 2000 && io.clouds.publisher().serving() == 0; ++i) {
    io.collect(); // serves the checker's join
    std::this_thread::sleep_for(1ms);
  }

  auto cloud = io.clouds.loan(); // loan() does not clear a sample: write every field
  if (!cloud)
    return 1;
  cloud->stamp(zc::idl::monotonic_ns());
  cloud->origin_x(0.f); // a field of Vec3 origin: origin.x in the header
  cloud->origin_y(0.f);
  cloud->origin_z(1.8f);
  auto points = cloud->points();
  points.resize(kPoints);
  auto x = points.x();
  auto y = points.y();
  auto z = points.z();
  for (std::size_t i = 0; i < kPoints; ++i) {
    x[i] = static_cast<float>(i % 50) * 0.2f;
    y[i] = static_cast<float>(i / 50) * 0.2f - 2.f;
    z[i] = i == 500 ? -2.4f : -1.8f; // the ground, 1.8 m below the lidar, and one hole
  }
  cloud->detections().resize(0);
  cloud->source("roof lidar");
  return io.clouds.publish(std::move(cloud)) ? 0 : 1;
}

} // namespace

int main() {
  zc::idl::Options options;
  options.topic_prefix = "/mvp" + std::to_string(::getpid());
  options.same_user    = true;

  const pid_t checker = ::fork();
  if (checker == 0)
    std::exit(check_heights(options));

  const int written = write_cloud(options);
  int       status  = 0;
  ::waitpid(checker, &status, 0);
  return written == 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 1;
}
