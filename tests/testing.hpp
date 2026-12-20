// Minimal test harness: no external dependencies.
#pragma once

#include <cstdio>
#include <vector>

namespace zt {

struct Case {
  const char *name;
  void (*fn)();
};

inline std::vector<Case> &registry() {
  static std::vector<Case> r;
  return r;
}

inline int &failures() {
  static int n = 0;
  return n;
}

struct Registrar {
  Registrar(const char *name, void (*fn)()) { registry().push_back({name, fn}); }
};

} // namespace zt

#define ZT_TEST(name)                                                                              \
  static void            name();                                                                   \
  static ::zt::Registrar zt_registrar_##name(#name, &name);                                        \
  static void            name()

#define ZT_CHECK(cond)                                                                             \
  do {                                                                                             \
    if (!(cond)) {                                                                                 \
      std::fprintf(stderr, "    CHECK failed: %s  (%s:%d)\n", #cond, __FILE__, __LINE__);          \
      ++::zt::failures();                                                                          \
    }                                                                                              \
  } while (0)
