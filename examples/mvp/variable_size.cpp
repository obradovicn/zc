// Use case: samples with variable-size parts.
//
// A PointCloud (idl/demo.zidl) has a fixed part and up to 4096 points, 16 detections and a 64-byte
// source name. The publisher lays the variable parts out behind the fixed part with the loan's
// Arena; each field stores an offset and a count, never a pointer. The subscriber reaches them
// through the sample's SampleView, which checks every offset and count against the sample's size.
#include <cstdio>

#include "demo.zidl.hpp"
#include "zc/direct/direct.hpp"

namespace zd = zc::direct;
using Topic  = demo::PointCloudTopic;

int main() {
  zd::LocalDomain<Topic> domain  = zd::make_local_domain<Topic>();
  zd::Publisher<Topic>   raw_pub = domain.publisher();
  zd::Subscriber<Topic>  raw_sub = domain.subscribe(0);

  zd::TypedPublisher<Topic>  pub(raw_pub);
  zd::TypedSubscriber<Topic> sub(raw_sub);

  while (raw_sub.state() != zd::SubscriberState::kServing) {
    raw_pub.collect();
    raw_sub.refresh();
  }

  auto loan      = pub.loan();
  loan->stamp_ns = 42;
  loan->origin   = demo::Vec3{0.f, 0.f, 1.5f};

  demo::Vec3 *out = loan.arena().allocate(loan->points, 1000); // room behind the fixed part
  if (out == nullptr)
    return 1; // the buffer is full: nothing was set
  for (int i = 0; i < 1000; ++i)
    out[i] = demo::Vec3{static_cast<float>(i), 0.f, 0.f};

  if (!loan.arena().assign(loan->source, "roof lidar"))
    return 1;

  const std::size_t bytes = loan.arena().used();
  (void)pub.publish(std::move(loan)); // publishes the fixed part and what the arena placed

  auto cloud = sub.take(); // validate() already checked every field against the sample
  if (!cloud)
    return 1;

  const auto points = cloud->view().view((*cloud)->points, 4096); // Span<Vec3>, or nullopt
  const auto source = cloud->view().text((*cloud)->source, 64);   // std::string_view, or nullopt
  if (!points || points->empty() || !source)
    return 1;

  std::printf("%zu of %zu buffer bytes used: %zu points, the last at x = %.0f, from '%.*s'\n",
              bytes, Topic::kBufferSize, points->size(), (*points)[points->size() - 1].x,
              static_cast<int>(source->size()), source->data());
  return points->size() == 1000 && *source == "roof lidar" ? 0 : 1;
}
