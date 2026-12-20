// The intrusive list behind a subscriber's live samples.
#include "direct/support.hpp"
#include "testing.hpp"

using namespace zt::direct;

namespace {

struct Item : private ListLink<Item> {
  int id;
  explicit Item(int i) : id(i) {}

private:
  friend class IntrusiveList<Item>;
};

int ids(IntrusiveList<Item> &l, int *out) {
  int n = 0;
  l.drain([&](Item &i) { out[n++] = i.id; });
  return n;
}

} // namespace

ZT_TEST(intrusive_list_pushes_to_the_front_and_drains_everything) {
  IntrusiveList<Item> l;
  Item                a(1), b(2), c(3);

  ZT_CHECK(l.empty());
  l.push_front(&a);
  l.push_front(&b);
  l.push_front(&c);

  int got[3];
  ZT_CHECK(ids(l, got) == 3 && got[0] == 3 && got[1] == 2 && got[2] == 1);
  ZT_CHECK(l.empty());
}

ZT_TEST(intrusive_list_removes_from_the_head_middle_and_tail) {
  IntrusiveList<Item> l;
  Item                a(1), b(2), c(3), d(4);
  l.push_front(&a);
  l.push_front(&b);
  l.push_front(&c);
  l.push_front(&d); // d c b a

  l.remove(&c); // middle
  l.remove(&d); // head
  l.remove(&a); // tail

  int got[4];
  ZT_CHECK(ids(l, got) == 1 && got[0] == 2);
}

ZT_TEST(intrusive_list_replace_puts_the_new_element_in_the_old_place) {
  IntrusiveList<Item> l;
  Item                a(1), b(2), c(3), moved(20);
  l.push_front(&a);
  l.push_front(&b);
  l.push_front(&c); // c b a

  l.replace(&b, &moved);
  l.replace(&c, &b); // head

  int got[3];
  ZT_CHECK(ids(l, got) == 3 && got[0] == 2 && got[1] == 20 && got[2] == 1);
}
