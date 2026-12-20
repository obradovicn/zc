// Sealed shared-memory objects for processes (Linux memfd).
//
// Every object is created by its only writer, sealed so that nobody can ever
// resize it (a shrink would make every other mapping fault), and handed to
// readers through a separate read-only file description: a mapping made from
// it can never be turned writable, not even with mprotect().
#pragma once

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstddef>
#include <cstdio>
#include <string>
#include <utility>

namespace zc::direct::posix {

// Owns a file descriptor.
class Fd {
public:
  Fd() = default;
  explicit Fd(int fd) : fd_(fd) {}
  Fd(Fd &&o) noexcept : fd_(std::exchange(o.fd_, -1)) {}
  Fd &operator=(Fd &&o) noexcept {
    if (this != &o)
      reset(std::exchange(o.fd_, -1));
    return *this;
  }

  Fd(const Fd &)            = delete;
  Fd &operator=(const Fd &) = delete;
  ~Fd() { reset(); }

  int      get() const { return fd_; }
  explicit operator bool() const { return fd_ >= 0; }
  int      release() { return std::exchange(fd_, -1); }

  void reset(int fd = -1) {
    if (fd_ >= 0)
      ::close(fd_);
    fd_ = fd;
  }

private:
  int fd_ = -1;
};

enum class Access : unsigned char { kReadOnly, kReadWrite };

// A new object of `bytes` zero bytes whose size can never change again.
inline Fd create_sealed(const std::string &name, std::size_t bytes) {
  Fd fd(::memfd_create(name.c_str(), MFD_CLOEXEC | MFD_ALLOW_SEALING));

  if (!fd || ::ftruncate(fd.get(), static_cast<off_t>(bytes)) != 0 ||
      ::fcntl(fd.get(), F_ADD_SEALS, F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL) != 0)
    return Fd{};

  return fd;
}

// The same object through a new, read-only file description.
inline Fd reopen_read_only(const Fd &fd) {
  char path[48];
  std::snprintf(path, sizeof path, "/proc/self/fd/%d", fd.get());
  return Fd(::open(path, O_RDONLY | O_CLOEXEC));
}

// A mapped object. Mapping one received from another party checks first that
// it can no longer shrink and is large enough, so it can never fault.
class Mapping {
public:
  Mapping(Mapping &&o) noexcept
      : data_(std::exchange(o.data_, nullptr)), bytes_(std::exchange(o.bytes_, 0)) {}

  Mapping &operator=(Mapping &&o) noexcept {
    if (this != &o) {
      unmap();
      data_  = std::exchange(o.data_, nullptr);
      bytes_ = std::exchange(o.bytes_, 0);
    }
    return *this;
  }

  Mapping()                           = default;
  Mapping(const Mapping &)            = delete;
  Mapping &operator=(const Mapping &) = delete;
  ~Mapping() { unmap(); }

  static Mapping map(const Fd &fd, std::size_t bytes, Access access) {
    struct stat st {};

    // TODO: F_GET_SEALS is linux specific command
    // TODO: st_size < 0 and st_size < bytes is it the same?
    const int seals = fd ? ::fcntl(fd.get(), F_GET_SEALS) : -1;
    if (!fd || ::fstat(fd.get(), &st) != 0 || st.st_size < 0 ||
        static_cast<std::size_t>(st.st_size) < bytes || seals < 0 || (seals & F_SEAL_SHRINK) == 0)
      return Mapping{};

    const int prot = access == Access::kReadOnly ? PROT_READ : PROT_READ | PROT_WRITE;

    void *p = ::mmap(nullptr, bytes, prot, MAP_SHARED, fd.get(), 0);
    if (p == MAP_FAILED)
      return Mapping{};

    Mapping m;
    m.data_  = p;
    m.bytes_ = bytes;

    return m;
  }

  void       *get() const { return data_; }
  std::size_t size() const { return bytes_; }
  explicit    operator bool() const { return data_ != nullptr; }

private:
  void unmap() {
    if (data_ != nullptr)
      ::munmap(data_, bytes_);

    data_  = nullptr;
    bytes_ = 0;
  }

  void       *data_  = nullptr;
  std::size_t bytes_ = 0;
};

} // namespace zc::direct::posix
