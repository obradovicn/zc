// Use case: samples whose lists and texts vary in size.
//
// A PointCloud (examples/mvp/idl/idl/demo.lua) has up to 4096 points, 16 detections and a 64-character
// source. In plain C, the representation every model has, a list keeps its count and room for its maximum,
// a text its length and its characters: one struct of fixed size, without pointers or offsets. The writer
// sets the counts; the reader reads each count once and never past the maximum. Deployment variable_size.
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>

#include "cloud_reader/io.hpp"
#include "cloud_writer/io.hpp"

using namespace std::chrono_literals;

static int read_cloud(const zc::idl::Options &options) {
  cloud_reader::Io io(options);
  auto             cloud = io.cloud_in.wait_for(2s);
  if (!cloud)
    return 1;

  const auto points = cloud->points.view(); // Span<Vec3>: the count, read once, at most 4096
  const auto source = cloud->source.view(); // std::string_view: the length, at most 64
  if (points.empty())
    return 1;
  std::printf("%zu points, the last at x = %.0f, from '%.*s', in a sample of %zu bytes\n",
              points.size(), points[points.size() - 1].x, static_cast<int>(source.size()),
              source.data(), sizeof(demo::PointCloud));
  return points.size() == 1000 && source == "roof lidar" ? 0 : 1;
}

static int write_cloud(const zc::idl::Options &options) {
  cloud_writer::Io io(options);
  for (int i = 0; i < 2000 && io.clouds.publisher().serving() == 0; ++i) {
    io.collect();
    std::this_thread::sleep_for(1ms);
  }

  auto loan    = io.clouds.loan();
  loan->stamp  = zc::idl::monotonic_ns();
  loan->origin = demo::Vec3{0.f, 0.f, 1.5f};
  if (!loan->points.resize(1000)) // false above the maximum, 4096: nothing changes then
    return 1;
  for (std::uint32_t i = 0; i < 1000; ++i)
    loan->points.items[i] = demo::Vec3{static_cast<float>(i), 0.f, 0.f};
  loan->detections.resize(0);             // loan() does not clear a sample: every count is set
  if (!loan->source.assign("roof lidar")) // false above 64 characters
    return 1;
  return io.clouds.publish(std::move(loan)) ? 0 : 1; // always sizeof(PointCloud)
}

int main() {
  zc::idl::Options options;
  options.topic_prefix = "/mvp" + std::to_string(::getpid());
  options.same_user    = true;

  const pid_t reader = ::fork();
  if (reader == 0)
    std::exit(read_cloud(options));

  const int written = write_cloud(options);
  int       status  = 0;
  ::waitpid(reader, &status, 0);
  return written == 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 1;
}
