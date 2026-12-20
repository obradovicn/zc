#include <cstdio>
#include <cstring>

#include "testing.hpp"

int main(int argc, char **argv) {
  const char *filter = argc > 1 ? argv[1] : nullptr;
  int         ran    = 0;
  int         failed = 0;

  for (const auto &c : zt::registry()) {
    if (filter != nullptr && std::strstr(c.name, filter) == nullptr)
      continue;

    const int before = zt::failures();
    c.fn();
    const bool ok = zt::failures() == before;
    std::printf("[%s] %s\n", ok ? " ok " : "FAIL", c.name);

    ++ran;
    if (!ok)
      ++failed;
  }

  std::printf("\n%d test(s), %d failed\n", ran, failed);

  return failed == 0 ? 0 : 1;
}
