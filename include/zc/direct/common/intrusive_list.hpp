// A doubly linked list whose links live inside the elements: no allocation,
// and an element can unlink itself in O(1). The list does not own its
// elements. An element derives privately from ListLink<T> and befriends
// IntrusiveList<T>.
#pragma once

namespace zc::direct {

template <class T> struct ListLink {
  T *prev = nullptr;
  T *next = nullptr;
};

template <class T> class IntrusiveList {
public:
  bool empty() const { return head_ == nullptr; }

  void push_front(T *n) {
    n->prev = nullptr;
    n->next = head_;

    if (head_ != nullptr)
      head_->prev = n;
    head_ = n;
  }

  // `to` takes the place of `from` (the element moved).
  void replace(T *from, T *to) {
    to->prev = from->prev;
    to->next = from->next;

    if (to->prev != nullptr)
      to->prev->next = to;
    else
      head_ = to;

    if (to->next != nullptr)
      to->next->prev = to;
  }

  void remove(T *n) {
    if (n->prev != nullptr)
      n->prev->next = n->next;
    else
      head_ = n->next;

    if (n->next != nullptr)
      n->next->prev = n->prev;
  }

  // Calls f on every element, then empties the list. f may destroy or
  // detach the element it gets.
  template <class F> void drain(F &&f) {
    for (T *n = head_; n != nullptr;) {
      T *next = n->next;
      f(*n);
      n = next;
    }

    head_ = nullptr;
  }

private:
  T *head_ = nullptr;
};

} // namespace zc::direct
