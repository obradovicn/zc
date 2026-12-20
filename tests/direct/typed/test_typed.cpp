// Typed topics from IDL, variable parts, validation, integrity gate, naming.
#include <cstring>

#include "demo.zidl.hpp"
#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

namespace {

template <class Topic> struct Typed {
  LocalDomain<Topic>    domain = make_local_domain<Topic>();
  Publisher<Topic>      raw    = domain.publisher(OnMisuse::kCount);
  TypedPublisher<Topic> pub{raw};
};

} // namespace

ZT_TEST(typed_a_fixed_size_sample_is_read_in_place) {
  Typed<demo::WheelSpeedTopic> t;

  auto raw_sub = t.domain.subscribe(0, {Delivery::kLatest});

  TypedSubscriber<demo::WheelSpeedTopic> sub(raw_sub);
  pump(t.raw, raw_sub);

  auto loan          = t.pub.loan();
  loan->stamp_ns     = 123;
  loan->speed_mps[2] = 4.5f;
  loan->health       = demo::Health::degraded;
  ZT_CHECK(t.pub.publish(std::move(loan)));

  auto s = sub.take();
  ZT_CHECK(s && (*s)->stamp_ns == 123 && (*s)->speed_mps[2] == 4.5f &&
           (*s)->health == demo::Health::degraded);
}

ZT_TEST(typed_variable_parts_round_trip_through_the_arena) {
  Typed<demo::PointCloudTopic> t;

  auto raw_sub = t.domain.subscribe(0);

  TypedSubscriber<demo::PointCloudTopic> sub(raw_sub);
  pump(t.raw, raw_sub);

  auto        loan   = t.pub.loan();
  demo::Vec3 *points = loan.arena().allocate(loan->points, 100);
  ZT_CHECK(points != nullptr);

  for (int i = 0; i < 100; ++i)
    points[i] = demo::Vec3{float(i), 0.f, 1.f};
  ZT_CHECK(loan.arena().assign(loan->source, "front"));
  ZT_CHECK(t.pub.publish(std::move(loan)));

  auto s = sub.take();
  ZT_CHECK(s.has_value());

  const auto p   = s->view().view(s.value()->points, 4096);
  const auto src = s->view().text(s.value()->source, 64);
  ZT_CHECK(p && p->size() == 100 && (*p)[99].x == 99.f);
  ZT_CHECK(src && *src == "front");
}

ZT_TEST(typed_the_arena_refuses_what_does_not_fit) {
  Typed<demo::PointCloudTopic> t;
  auto                         loan = t.pub.loan();
  ZT_CHECK(loan.arena().allocate(loan->points, 5000) == nullptr); // larger than the buffer
  ZT_CHECK(loan->points.count == 0 && loan.arena().used() == sizeof(demo::PointCloud));
  ZT_CHECK(loan.arena().allocate(loan->points, 4096) != nullptr); // the declared bound fits
}

ZT_TEST(typed_malformed_samples_are_rejected_before_anyone_reads_them) {
  Typed<demo::PointCloudTopic> t;

  auto raw_sub = t.domain.subscribe(0);

  TypedSubscriber<demo::PointCloudTopic> sub(raw_sub);
  pump(t.raw, raw_sub);

  auto outside    = t.pub.loan(); // offset past the end of the sample
  outside->points = zc::direct::Seq<demo::Vec3>{40000, 1000};
  (void)t.pub.publish(std::move(outside));

  auto too_many = t.pub.loan(); // more than the declared bound
  too_many.arena().allocate(too_many->detections, 17);
  (void)t.pub.publish(std::move(too_many));
  ZT_CHECK(!sub.take() && sub.rejected() == 2);

  auto  bad_enum = t.pub.loan();
  auto *d        = bad_enum.arena().allocate(bad_enum->detections, 1);
  std::memset(d, 0, sizeof *d);
  std::memset(&d->health, 7, 1); // not a Health
  (void)t.pub.publish(std::move(bad_enum));
  ZT_CHECK(!sub.take() && sub.rejected() == 3);

  ZT_CHECK(t.raw.check_invariants());
}

ZT_TEST(typed_a_view_never_leaves_the_sample_even_if_the_field_changes_later) {
  std::uint8_t                         bytes[64] = {};
  const SampleView                     view(bytes, sizeof bytes);
  const zc::direct::Seq<std::uint32_t> ok{16, 4}, past{60, 2}, wrap{8, 0xFFFFFFFFu}, odd{3, 1};
  ZT_CHECK(view.view(ok) && view.view(ok)->size() == 4);
  ZT_CHECK(!view.view(past) && !view.view(wrap) && !view.view(odd));
  ZT_CHECK(!view.view(ok, 3)); // above the bound the reader asked for
}

ZT_TEST(typed_a_strict_subscriber_reads_a_lower_integrity_publisher_only_through_snapshots) {
  Typed<demo::PointCloudTopic> t; // integrity QM

  auto raw_sub =
      t.domain.subscribe(0, {Delivery::kQueue, false, 0, Integrity::kB, OnMisuse::kCount});

  TypedSubscriber<demo::PointCloudTopic> sub(raw_sub);
  pump(t.raw, raw_sub);
  ZT_CHECK(!raw_sub.zero_copy_allowed() && raw_sub.publisher_integrity() == Integrity::kQM);

  auto loan      = t.pub.loan();
  loan->stamp_ns = 77;
  (void)t.pub.publish(std::move(loan));
  ZT_CHECK(!sub.take() && raw_sub.misuse().count(Misuse::kZeroCopyForbidden) == 1);

  static TypedSubscriber<demo::PointCloudTopic>::Snapshot snap;
  ZT_CHECK(sub.take_snapshot(snap) && snap.value().stamp_ns == 77 && snap.seq == 1);

  t.raw.collect();
  ZT_CHECK(t.raw.held(0) == 0); // the buffer went back at once
}

ZT_TEST(typed_a_subscriber_of_another_type_is_refused) {
  Typed<demo::WheelSpeedTopic> t;
  auto wrong = t.domain.subscribe(0, {Delivery::kQueue, false, demo::PointCloudTopic::kTypeId});
  ZT_CHECK(wrong.state() == SubscriberState::kRefused && wrong.refusal() == Refusal::kTypeMismatch);
  static_assert(demo::WheelSpeedTopic::kTypeId != demo::PointCloudTopic::kTypeId);
}

ZT_TEST(topic_names_follow_the_rules) {
  static_assert(is_valid_topic_name("/chassis/wheel_speed"));
  static_assert(is_valid_topic_name("/perception/camera/front/image"));

  ZT_CHECK(check_topic_name("").error == TopicNameError::kEmpty);
  ZT_CHECK(check_topic_name("chassis/speed").error == TopicNameError::kNotAbsolute);
  ZT_CHECK(check_topic_name("/speed").error == TopicNameError::kTooFewSegments);
  ZT_CHECK(check_topic_name("/a/b/").error == TopicNameError::kEmptySegment);
  ZT_CHECK(check_topic_name("/a//b").error == TopicNameError::kEmptySegment);
  ZT_CHECK(check_topic_name("/Chassis/speed").error == TopicNameError::kBadFirstChar);
  ZT_CHECK(check_topic_name("/chassis/speed-mps").error == TopicNameError::kBadChar);
  ZT_CHECK(check_topic_name("/chassis/1speed").error == TopicNameError::kBadFirstChar);
  ZT_CHECK(check_topic_name("/zc/internal").error == TopicNameError::kReserved);
  ZT_CHECK(check_topic_name("/a/b/c/d/e/f/g/h/i").error == TopicNameError::kTooManySegments);
  ZT_CHECK(check_topic_name("/a/" + std::string(33, 'x')).error == TopicNameError::kSegmentTooLong);
  ZT_CHECK(check_topic_name("/" + std::string(30, 'a') + "/" + std::string(30, 'b') + "/" +
                            std::string(40, 'c'))
               .error == TopicNameError::kTooLong);
}
