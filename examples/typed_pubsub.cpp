// Typed samples from IDL (idl/demo.zidl, generated into idl/demo.zidl.hpp):
//
//   1. a variable-size sample: the publisher lays out its sequences and its
//      string after the fixed part with an Arena; the reader reads them in
//      place through checked views
//   2. a sample whose sequence runs past its end (what a faulty publisher could
//      write) never reaches the application
//   3. the integrity gate: a reader that needs more integrity than the
//      publisher is developed to gets checked private copies, never zero copy
//   4. topic names
#include <cstdio>
#include <utility>

#include "demo.zidl.hpp"
#include "zc/direct/direct.hpp"

namespace {

namespace zd = zc::direct;

int failures = 0;

void expect(bool ok, const char *what) {
  std::printf("  %-66s %s\n", what, ok ? "ok" : "FAILED");
  failures += ok ? 0 : 1;
}

template <class Topic> struct Pair {
  zd::LocalDomain<Topic>     domain  = zd::make_local_domain<Topic>();
  zd::Publisher<Topic>       raw_pub = domain.publisher(zd::OnMisuse::kCount);
  zd::Subscriber<Topic>      raw_sub;
  zd::TypedPublisher<Topic>  pub{raw_pub};
  zd::TypedSubscriber<Topic> sub{raw_sub};

  explicit Pair(typename zd::Subscriber<Topic>::Options o = {}) : raw_sub(domain.subscribe(0, o)) {
    for (int i = 0; i < 3; ++i) { // attach, join, admit
      raw_pub.collect();
      raw_sub.refresh();
    }
  }
};

} // namespace

int main() {
  std::printf("1. %s: a point cloud with variable parts\n",
              std::string(demo::PointCloudTopic::kName).c_str());
  {
    Pair<demo::PointCloudTopic> t;

    auto loan      = t.pub.loan();
    loan->stamp_ns = 1000;
    loan->origin   = demo::Vec3{1.f, 2.f, 0.5f};

    demo::Vec3 *points = loan.arena().allocate(loan->points, 1000);
    for (int i = 0; points != nullptr && i < 1000; ++i)
      points[i] = demo::Vec3{static_cast<float>(i), 0.f, 1.f};

    demo::Detection *found = loan.arena().allocate(loan->detections, 2);
    if (found != nullptr) {
      found[0] = demo::Detection{demo::Vec3{10.f, 0.f, 0.f}, 0.9f, demo::Health::ok};
      found[1] = demo::Detection{demo::Vec3{0.f, 5.f, 0.f}, 0.4f, demo::Health::degraded};
    }

    const bool        named = loan.arena().assign(loan->source, "roof");
    const std::size_t bytes = loan.arena().used();
    expect(points != nullptr && found != nullptr && named && t.pub.publish(std::move(loan)),
           "laid out with the arena and published");

    auto       s    = t.sub.take();
    const auto pts  = s ? s->view().view((*s)->points, 4096) : std::nullopt;
    const auto dets = s ? s->view().view((*s)->detections, 16) : std::nullopt;
    const auto src  = s ? s->view().text((*s)->source, 64) : std::nullopt;
    expect(pts && pts->size() == 1000 && (*pts)[999].x == 999.f && dets && dets->size() == 2 &&
               (*dets)[1].health == demo::Health::degraded && src && *src == "roof",
           "1000 points, 2 detections and the source read in place");
    std::printf("     %zu of %zu buffer bytes used\n", bytes, demo::PointCloudTopic::kBufferSize);
  }

  std::printf("2. a malformed sample\n");
  {
    Pair<demo::PointCloudTopic> t;

    auto loan           = t.pub.loan();
    loan->points.offset = 64;
    loan->points.count  = 1000000; // far more points than the buffer holds

    (void)t.pub.publish(std::move(loan));
    expect(!t.sub.take() && t.sub.rejected() == 1,
           "points running past the end: given back, counted, never seen");
  }

  std::printf("3. %s: the integrity gate\n", std::string(demo::WheelSpeedTopic::kName).c_str());
  {
    zd::Subscriber<demo::WheelSpeedTopic>::Options o;
    o.zero_copy_integrity = zd::Integrity::kD; // this reader trusts D in place only
    o.on_misuse           = zd::OnMisuse::kCount;
    Pair<demo::WheelSpeedTopic> t(o);

    auto loan          = t.pub.loan();
    loan->speed_mps[0] = 12.5f;
    loan->health       = demo::Health::ok;
    loan->counter      = 7;

    (void)t.pub.publish(std::move(loan));
    expect(!t.sub.take() && t.raw_sub.misuse().count(zd::Misuse::kZeroCopyForbidden) == 1,
           "publisher developed to B, reader needs D: no zero copy");

    zd::TypedSubscriber<demo::WheelSpeedTopic>::Snapshot copy;
    expect(t.sub.take_snapshot(copy) && copy.value().speed_mps[0] == 12.5f &&
               copy.value().counter == 7,
           "a checked private copy instead");
  }

  std::printf("4. topic names\n");
  for (const char *name : {"/chassis/wheel_speed", "/Chassis/wheel_speed", "/chassis//speed",
                           "/speed", "/zc/internal"}) {
    const auto check = zd::check_topic_name(name);
    std::printf("  %-24s %s\n", name, check ? "valid" : zd::to_string(check.error));
  }

  expect(zd::is_valid_topic_name("/chassis/wheel_speed") &&
             !zd::is_valid_topic_name("/Chassis/wheel_speed"),
         "names are checked at compile time for typed topics");

  std::printf("%s\n", failures == 0 ? "ok" : "FAILED");
  return failures == 0 ? 0 : 1;
}
