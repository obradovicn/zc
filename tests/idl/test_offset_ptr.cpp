// OffsetPtr, SampleWriter and SampleReader: a sample with pointers inside means the same at any address, and
// whatever a faulty publisher writes, the reader stays inside the sample and comes to an end.
#include <cstdint>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "direct/support.hpp"
#include "testing.hpp"
#include "zc/idl/offset_ptr.hpp"

using namespace zc::idl;

namespace {

struct Point {
  float x, y;
};

struct Part {
  std::uint32_t    id;
  Text<8>          name;
  OffsetPtr<Point> outline;
  OffsetPtr<Part>  children;
};

struct Robot {
  std::uint64_t   stamp;
  OffsetPtr<Part> parts;
};

struct Larger : zt::direct::Small {
  static constexpr std::size_t kBufferSize = 1024;
};

static_assert(sizeof(OffsetPtr<Part>) == 8 && alignof(OffsetPtr<Part>) == 4);
static_assert(std::is_trivially_copyable_v<Part> && std::is_standard_layout_v<Part>);
static_assert(!std::is_copy_constructible_v<SampleReader>, "a copy would forget that it is broken");

// Memory of exactly `size` bytes, so that the address sanitizer sees every step outside.
struct Memory {
  explicit Memory(std::size_t n, int fill = 0xEE)
      : size(n), bytes(new (std::align_val_t{64}) std::uint8_t[n]) {
    std::memset(bytes, fill, n);
  }
  Memory(const void *from, std::size_t n) : Memory(n) { std::memcpy(bytes, from, n); }
  Memory(const Memory &)            = delete;
  Memory &operator=(const Memory &) = delete;
  ~Memory() { ::operator delete[](bytes, std::align_val_t{64}); }

  std::size_t   size;
  std::uint8_t *bytes;
};

void set(Part *p, std::uint32_t id, const char *name) {
  p->id = id;
  (void)p->name.assign(name);
}

// 1 body (three points) with 2 arm (3 hand, 4 tool) and 5 leg; 6 lamp
std::uint32_t build(void *data, std::size_t capacity) {
  SampleWriter out(data, capacity);
  Robot *const robot = out.root<Robot>();
  robot->stamp       = 42;

  Part *const top = out.make(robot->parts, 2);
  set(&top[0], 1, "body");
  set(&top[1], 6, "lamp");
  Point *const outline = out.make(top[0].outline, 3);
  for (int i = 0; i < 3; ++i)
    outline[i] = {float(i), float(i) * 2};
  Part *const body = out.make(top[0].children, 2);
  set(&body[0], 2, "arm");
  set(&body[1], 5, "leg");
  Part *const arm = out.make(body[0].children, 2);
  set(&arm[0], 3, "hand");
  set(&arm[1], 4, "tool");

  ZT_CHECK(out.ok());
  return out.size();
}

std::string walk_all(SampleReader &in) {
  std::string  seen;
  const Robot *robot = in.root<Robot>();
  if (robot != nullptr)
    in.walk(robot->parts, &Part::children, [&](const Part &p, unsigned depth) {
      seen += std::to_string(p.id) + "@" + std::to_string(depth) + " ";
    });
  return seen;
}

// A sample with n parts in a row that point to nothing yet; the robot has the first one.
struct Chain {
  Memory memory;
  Robot *robot;
  Part  *parts;

  explicit Chain(std::size_t n) : memory(sizeof(Robot) + n * sizeof(Part)) {
    SampleWriter out(memory.bytes, memory.size);
    robot = out.root<Robot>();
    parts = out.make(robot->parts, n);
    ZT_CHECK(out.ok() && out.size() == memory.size);
    robot->parts.count = 1;
  }
  OffsetPtr<Part> to(std::size_t i, std::uint32_t count = 1) const {
    return {static_cast<std::uint32_t>(sizeof(Robot) + i * sizeof(Part)), count};
  }
};

} // namespace

ZT_TEST(offset_ptr_a_sample_means_the_same_at_another_address) {
  Memory              a(4096);
  const std::uint32_t size = build(a.bytes, a.size);
  Memory              b(a.bytes, size);
  std::memset(a.bytes, 0xFF, a.size); // nothing may lead back

  SampleReader in(b.bytes, b.size);
  const Robot *robot = in.root<Robot>();
  ZT_CHECK(robot != nullptr && robot->stamp == 42);

  const Span<Part> top = in.view(robot->parts);
  ZT_CHECK(top.size() == 2 && top[1].name.view() == "lamp");
  ZT_CHECK(in.view(top[1].outline).empty() && in.get(top[1].children) == nullptr);
  const Span<Point> outline = in.view(top[0].outline);
  ZT_CHECK(outline.size() == 3 && outline[2].x == 2 && outline[2].y == 4);

  ZT_CHECK(walk_all(in) == "1@0 2@1 3@2 4@2 5@1 6@0 ");
  ZT_CHECK(in.ok());
}

ZT_TEST(offset_ptr_through_a_topic) {
  using namespace zt::direct;
  LocalDomain<Larger> domain{"/test/offset_ptr"};
  auto             pub = domain.publisher();
  auto             sub = domain.subscribe(0, {Delivery::kQueue});
  pub.collect();
  (void)sub.refresh();
  pub.collect();

  for (int i = 0; i < 20; ++i) { // every buffer more than once: old bytes must not matter
    auto loan = pub.loan();
    ZT_CHECK(bool(loan));
    const std::uint32_t size = build(loan.data(), loan.capacity());
    ZT_CHECK(bool(pub.publish(std::move(loan), size)));

    auto s = sub.take();
    ZT_CHECK(bool(s));
    SampleReader in(*s);
    ZT_CHECK(walk_all(in) == "1@0 2@1 3@2 4@2 5@1 6@0 " && in.ok());
  }
}

ZT_TEST(offset_ptr_new_items_point_to_nothing_in_a_used_buffer) {
  Memory       m(1024, 0xFF);
  SampleWriter out(m.bytes, m.size);
  Robot       *robot = out.root<Robot>();
  ZT_CHECK(robot->parts.offset == 0 && robot->parts.count == 0);
  for (Part *p = out.make(robot->parts, 4), *end = p + 4; p != end; ++p)
    ZT_CHECK(p->children.offset == 0 && p->outline.count == 0);
}

ZT_TEST(offset_ptr_writer_stops_at_the_end_of_the_buffer) {
  Memory       m(sizeof(Robot) + 2 * sizeof(Part));
  SampleWriter out(m.bytes, m.size);
  Robot       *robot = out.root<Robot>();
  Part        *parts = out.make(robot->parts, 2); // the last byte is used
  ZT_CHECK(parts != nullptr && out.ok() && out.size() == m.size);

  parts[0].outline = {8, 1};
  ZT_CHECK(out.make(parts[0].outline) == nullptr && !out.ok());
  ZT_CHECK(parts[0].outline.offset == 0 && parts[0].outline.count == 0);
  ZT_CHECK(out.size() == m.size);

  SampleWriter again(m.bytes, m.size);
  robot = again.root<Robot>();
  ZT_CHECK(again.make(robot->parts, 3) == nullptr && !again.ok());
  ZT_CHECK(again.make(robot->parts, ~std::size_t{0}) == nullptr);
  ZT_CHECK(again.make(robot->parts, ~std::size_t{0} / sizeof(Part) + 2) == nullptr); // bytes wrap around
  ZT_CHECK(again.make(robot->parts, 2) != nullptr && !again.ok()); // still false: something is missing
}

ZT_TEST(offset_ptr_writer_refuses_what_makes_no_sense) {
  Memory          m(256);
  OffsetPtr<Part> p{8, 1};

  SampleWriter no_root(m.bytes, m.size);
  ZT_CHECK(no_root.make(p) == nullptr && !no_root.ok());

  SampleWriter two_roots(m.bytes, m.size);
  ZT_CHECK(two_roots.root<Robot>() != nullptr && two_roots.root<Robot>() == nullptr && !two_roots.ok());

  SampleWriter empty_loan(nullptr, 256);
  ZT_CHECK(empty_loan.root<Robot>() == nullptr && !empty_loan.ok() && empty_loan.size() == 0);

  SampleWriter none(m.bytes, m.size);
  Robot       *robot = none.root<Robot>();
  ZT_CHECK(none.make(robot->parts, 0) == nullptr && none.ok()); // an empty list is no mistake
}

ZT_TEST(offset_ptr_items_are_aligned) {
  struct Root {
    OffsetPtr<char>   text;
    OffsetPtr<double> numbers;
  };
  struct alignas(32) Wide {
    float v[8];
  };
  Memory       m(512);
  SampleWriter out(m.bytes, m.size);
  Root        *root = out.root<Root>();
  std::memcpy(out.make(root->text, 3), "abc", 3);
  double *numbers = out.make(root->numbers, 2);
  ZT_CHECK(numbers != nullptr && reinterpret_cast<std::uintptr_t>(numbers) % alignof(double) == 0);
  numbers[0] = 1.5;
  OffsetPtr<Wide> wide;
  ZT_CHECK(reinterpret_cast<std::uintptr_t>(out.make(wide)) % 32 == 0);

  SampleReader in(m.bytes, out.size());
  ZT_CHECK(in.view(root->numbers)[0] == 1.5 && in.view(root->text)[2] == 'c' && in.get(wide) != nullptr);
  ZT_CHECK(in.ok());
}

ZT_TEST(offset_ptr_reader_refuses_what_leads_out_of_the_sample) {
  const std::uint32_t kEnd   = sizeof(Robot) + 2 * sizeof(Part);
  const std::uint32_t kFirst = sizeof(Robot);
  struct {
    const char     *what;
    OffsetPtr<Part> p;
    bool            ok;
  } const cases[] = {
      {"nothing", {0, 0}, true},
      {"both", {kFirst, 2}, true},
      {"the second", {kFirst + std::uint32_t(sizeof(Part)), 1}, true},
      {"one too many", {kFirst, 3}, false},
      {"starts too late", {kFirst + 4, 2}, false},
      {"starts at the end", {kEnd, 1}, false},
      {"starts behind the end", {kEnd + 4, 0}, false},
      {"far away", {4'000'000'000u, 5}, false},
      {"all the numbers there are", {kFirst, ~0u}, false},
      {"wraps around", {~0u - 3, ~0u}, false},
      {"not aligned", {kFirst + 1, 1}, false},
      {"items at offset 0", {0, 1}, false},
  };
  for (const auto &c : cases) {
    Chain t(2);
    t.robot->parts = c.p;
    SampleReader     in(t.memory.bytes, t.memory.size);
    const Span<Part> parts = in.view(in.root<Robot>()->parts);
    if (in.ok() != c.ok || parts.size() != (c.ok ? c.p.count : 0))
      std::fprintf(stderr, "    case: %s\n", c.what);
    ZT_CHECK(in.ok() == c.ok && parts.size() == (c.ok ? c.p.count : 0));
    ZT_CHECK((in.get(t.robot->parts) != nullptr) == (c.ok && c.p.count > 0));
  }

  Memory       small(sizeof(Robot) - 1);
  SampleReader in(small.bytes, small.size);
  ZT_CHECK(in.root<Robot>() == nullptr && !in.ok());
  SampleReader nothing(nullptr, 100);
  ZT_CHECK(nothing.root<Robot>() == nullptr && !nothing.ok());
}

ZT_TEST(offset_ptr_walk_comes_to_an_end) {
  const auto visits = [](Chain &t) {
    SampleReader in(t.memory.bytes, t.memory.size);
    std::size_t  n  = 0;
    const bool   ok = in.walk(t.robot->parts, &Part::children, [&](const Part &, unsigned) { ++n; });
    ZT_CHECK(ok == in.ok());
    return std::pair<bool, std::size_t>(ok, n);
  };

  Chain self(8);
  self.parts[0].children = self.to(0);
  ZT_CHECK(!visits(self).first && visits(self).second <= 8);

  Chain wide(40); // 40 children that are all the same 40: 40^32 visits with a limit on the depth alone
  wide.robot->parts = wide.to(0, 40);
  for (int i = 0; i < 40; ++i)
    wide.parts[i].children = wide.to(0, 40);
  ZT_CHECK(!visits(wide).first && visits(wide).second <= 40);

  Chain broken(4); // the second child is not there: nothing after it is visited
  broken.robot->parts      = broken.to(0, 3);
  broken.parts[1].children = {4'000'000'000u, 5};
  ZT_CHECK(!visits(broken).first && visits(broken).second == 2);
}

ZT_TEST(offset_ptr_walk_goes_as_deep_as_allowed) {
  const auto line = [](std::size_t n) {
    auto t = std::make_unique<Chain>(n);
    for (std::size_t i = 0; i + 1 < n; ++i)
      t->parts[i].children = t->to(i + 1);
    return t;
  };
  const auto deepest = [](const Chain &t, auto &&walk) {
    SampleReader in(t.memory.bytes, t.memory.size);
    unsigned     deep = 0;
    const bool   ok   = walk(in, t.robot->parts, [&](const Part &, unsigned depth) { deep = depth; });
    return std::pair<bool, unsigned>(ok, deep);
  };
  const auto walk32 = [](SampleReader &in, const OffsetPtr<Part> &p, auto &&visit) {
    return in.walk(p, &Part::children, visit);
  };
  const auto walk1 = [](SampleReader &in, const OffsetPtr<Part> &p, auto &&visit) {
    return in.walk<1>(p, &Part::children, visit);
  };

  ZT_CHECK(deepest(*line(32), walk32) == std::make_pair(true, 31u));
  ZT_CHECK(!deepest(*line(33), walk32).first);
  ZT_CHECK(!deepest(*line(100'000), walk32).first); // would be 100,000 calls deep
  ZT_CHECK(deepest(*line(1), walk1) == std::make_pair(true, 0u));
  ZT_CHECK(!deepest(*line(2), walk1).first);
}

// Damaged samples in memory of exactly their size: the address sanitizer watches.
ZT_TEST(offset_ptr_damaged_samples_do_no_harm) {
  Memory              good(4096);
  const std::uint32_t size = build(good.bytes, good.size);
  std::mt19937        random(1);
  unsigned            refused = 0;

  for (unsigned round = 0; round < 20'000; ++round) {
    const std::uint32_t cut = round % 4 == 0 ? std::uint32_t(random() % (size + 1)) : size;
    Memory              m(good.bytes, cut);
    for (unsigned hits = round % 5; hits > 0 && cut >= 4; --hits) {
      const auto value = std::uint32_t(random() % 2 != 0 ? random() : random() % size);
      std::memcpy(m.bytes + random() % (cut / 4) * 4, &value, 4);
    }

    SampleReader in(m.bytes, m.size);
    const Robot *robot = in.root<Robot>();
    std::size_t  n = 0, letters = 0;
    float        sum = 0;
    if (robot != nullptr)
      in.walk(robot->parts, &Part::children, [&](const Part &p, unsigned) {
        ++n;
        letters += p.name.view().size();
        for (const Point &q : in.view(p.outline))
          sum += q.x + q.y;
      });
    volatile float keep = sum;
    (void)keep;
    ZT_CHECK(n <= m.size / sizeof(Part) && letters <= n * 8);
    refused += !in.ok();
  }
  ZT_CHECK(refused > 1000 && refused < 20'000);
}
