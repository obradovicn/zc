// Must not compile: the numbers of a std::vector are not in the sample.
#include <vector>

#include "zc/idl/offset_ptr.hpp"

struct Bad {
  std::vector<float> numbers;
};

int main() {
  alignas(64) unsigned char buffer[256];
  zc::idl::SampleWriter     out(buffer, sizeof buffer);
  return out.root<Bad>() != nullptr;
}
