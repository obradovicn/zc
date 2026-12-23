// ground_filter: estimates the height of the ground from the scans of the front lidar. It reads three fields
// of a scan through its view, GroundInput. Whether it reads them in place or in a copy, and what each scan
// must pass first, comes from the deployment: in two_apps the driver is QM and the filter ASIL B, so the
// filter takes a partial snapshot (the header and the two columns it reads) and checks the copy.
//
//   ground_filter [--prefix /name] [--same-user] [--scans n]
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#include "ground_filter/io.hpp"

namespace {

struct GroundEstimate {
  double        sum      = 0;
  std::size_t   points   = 0;
  std::uint64_t stamp_ns = 0;

  void add(float z) {
    sum += z;
    ++points;
  }
  double height() const { return points > 0 ? sum / static_cast<double>(points) : 0; }
};

// The algorithm depends on its view only: not on the model's other fields, the layout, or whether the
// sample is a copy. It reads the count once: a fault in the driver could make values wrong, but could not
// make the loop run past a column.
GroundEstimate estimate_ground(const ground_filter::GroundInput &scan) {
  const auto        z     = scan.points().position_z(); // contiguous floats in PointCloud.columns
  const auto        valid = scan.points().valid();
  const std::size_t n     = scan.points().size();
  GroundEstimate    ground;
  for (std::size_t i = 0; i < n; ++i)
    if (valid[i])
      ground.add(z[i]);
  ground.stamp_ns = scan.stamp();
  return ground;
}

} // namespace

int main(int argc, char **argv) {
  zc::idl::Options options;
  unsigned         scans = 0; // 0: until the driver stops
  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--prefix") == 0 && i + 1 < argc)
      options.topic_prefix = argv[++i];
    else if (std::strcmp(argv[i], "--same-user") == 0)
      options.same_user = true;
    else if (std::strcmp(argv[i], "--scans") == 0 && i + 1 < argc)
      scans = static_cast<unsigned>(std::atoi(argv[++i]));
  }

  ground_filter::Io io(options); // joins in its slot; the driver checks the uid, both the layout
  if (!io.ok()) {
    std::fprintf(stderr, "ground_filter: %s\n", io.error().c_str());
    return 1;
  }

  unsigned got = 0, missed = 0;
  double   height = 0;
  while (scans == 0 || got < scans) {
    // A scan older than 150 ms, or with a value out of range, is counted and not given to the code.
    if (auto scan = io.ground_input.wait_for(std::chrono::milliseconds(500))) {
      const GroundEstimate ground = estimate_ground(*scan);
      height                      = ground.height();
      std::printf("scan %u: ground at %.2f m from %zu points\n", ++got, height, ground.points);
      missed = 0;
    } else if (++missed == 10) { // no valid scan for 5 s: degrade
      const zc::idl::Rejected &r = io.ground_input.rejected();
      std::fprintf(
          stderr,
          "ground_filter: no valid scan; rejected %llu malformed, %llu old, %llu out of range\n",
          static_cast<unsigned long long>(r.malformed), static_cast<unsigned long long>(r.age),
          static_cast<unsigned long long>(r.range));
      return 1;
    }
  }
  return std::fabs(height + 1.8) < 0.01 ? 0 : 1;
}
