// Replays only the shared-memory protocol of iceoryx2 v0.10.1 and of zc::direct,
// in iceoryx2's ping-pong loop: per sample the same loads, stores and atomic
// read-modify-writes on the same cache lines as the libraries, and nothing else.
// iceoryx2's offsets are those an instrumented build printed (patch_iceoryx2.py
// probe); only accesses that could be placed exactly are replayed. The real
// latency minus the replay is what the rest of each library's code costs.
//
//   g++ -std=c++17 -O2 -DNDEBUG replay_protocols.cpp -o replay_protocols -pthread
//   replay_protocols MODE CPU_A CPU_B ITERS
//
// Warm the cores up first and rotate the modes: see the Performance section of
// zc_direct.html in zec_docs. The two threads share no cache line besides the
// protocol's (a shared one makes the replay slower than the library itself).
//
//   MODE: zc | ice | ice-norecl (send does not collect returns)
//         ice-nolocal (counters and flags without locked instructions)
//         ice-nocas (pop advances read_position with a store) | ice-plain (both)
//         zc-index (the subscriber stores its read index into the publisher's avail line,
//                   which the publisher reads on every publish, as a queue push does)
//         zc-reap (the publisher collects returns on every publish) | zc-both
#include <pthread.h>
#include <sched.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>
#include <string>
#include <thread>

using u16 = std::uint16_t;
using u32 = std::uint32_t;
using u64 = std::uint64_t;
constexpr auto rlx = std::memory_order_relaxed;
constexpr auto acq = std::memory_order_acquire;
constexpr auto rel = std::memory_order_release;

static bool g_reclaim_in_send = true, g_local_rmw = true, g_pop_cas = true;
static bool g_zc_index = false, g_zc_reap_send = false; // iceoryx2 patterns added to zc

static void pin(int cpu) {
  cpu_set_t s;
  CPU_ZERO(&s);
  CPU_SET(cpu, &s);
  pthread_setaffinity_np(pthread_self(), sizeof s, &s);
}

template <class T> T *page_new() {
  const std::size_t bytes = (sizeof(T) + 4095) / 4096 * 4096;
  void *p = std::aligned_alloc(4096, bytes);
  std::memset(p, 0, bytes);
  return new (p) T();
}

// ---- iceoryx2: one connection's management page, offsets as in v0.10.1 ----------
struct IceShared {
  unsigned char head[0x60];
  std::atomic<u64> c_wp, c_rp;       // 0x060 completion queue (subscriber pushes)
  unsigned char pad1[0xA0 - 0x70];
  std::atomic<u64> s_wp, s_rp;       // 0x0A0 submission queue (publisher pushes)
  std::atomic<u64> s_slot[2];        // 0x0B0 capacity 1 + 1
  std::atomic<u64> c_slot[4];        // 0x0C0
  unsigned char pad2[0xF8 - 0xE0];
  std::atomic<u64> sample_size;      // 0x0F8 segment details: stored by every send
  std::atomic<bool> used[8];         // 0x100 used-chunk flags (publisher only)
};
static_assert(offsetof(IceShared, c_wp) == 0x60 && offsetof(IceShared, s_wp) == 0xA0 &&
              offsetof(IceShared, s_slot) == 0xB0 && offsetof(IceShared, c_slot) == 0xC0 &&
              offsetof(IceShared, sample_size) == 0xF8 && offsetof(IceShared, used) == 0x100);

struct alignas(64) IcePublisherLocal { // process-local in iceoryx2
  std::atomic<u64> refcnt[8];          // sample reference counters
  std::atomic<u64> loan_counter;
  std::atomic<u64> pool_head;          // the pool allocator's lock-free index set
  u64 free_[8];
  int nfree = 0;
};

inline u64 local_add(std::atomic<u64> &a, u64 d) {
  if (g_local_rmw)
    return a.fetch_add(d, rlx);
  const u64 v = a.load(rlx);
  a.store(v + d, rlx);
  return v;
}
inline u64 local_sub(std::atomic<u64> &a, u64 d) {
  if (g_local_rmw)
    return a.fetch_sub(d, rlx);
  const u64 v = a.load(rlx);
  a.store(v - d, rlx);
  return v;
}
inline void flag(std::atomic<bool> &a, bool v) {
  if (g_local_rmw)
    (void)a.exchange(v, rlx);
  else
    a.store(v, rlx);
}
inline void pool_touch(IcePublisherLocal &l) { // acquire/release in the index set: one CAS
  u64 h = l.pool_head.load(rlx);
  if (g_local_rmw)
    l.pool_head.compare_exchange_strong(h, h + 1, acq, rlx);
  else
    l.pool_head.store(h + 1, rlx);
}

void ice_reclaim(IceShared &sh, IcePublisherLocal &l) {
  for (;;) {
    const u64 rp = sh.c_rp.load(rlx);
    if (rp == sh.c_wp.load(acq))
      return;
    const u64 v = sh.c_slot[rp % 4].load(rlx);
    sh.c_rp.store(rp + 1, rel);
    (void)sh.sample_size.load(rlx); // index = offset / sample_size
    flag(sh.used[v], false);
    if (local_sub(l.refcnt[v], 1) == 1) {
      pool_touch(l);
      l.free_[l.nfree++] = v;
    }
  }
}
u64 ice_loan(IceShared &sh, IcePublisherLocal &l) {
  ice_reclaim(sh, l);
  pool_touch(l);
  const u64 v = l.free_[--l.nfree];
  local_add(l.refcnt[v], 1);
  local_add(l.loan_counter, 1);
  return v;
}
void ice_send(IceShared &sh, IcePublisherLocal &l, u64 v) {
  if (g_reclaim_in_send)
    ice_reclaim(sh, l);
  sh.sample_size.store(64, rlx);
  flag(sh.used[v], true);
  const u64 wp = sh.s_wp.load(acq);
  u64 rp = sh.s_rp.load(rlx);
  const bool full = wp == rp + 1;
  sh.s_slot[wp % 2].store(v, rlx);
  sh.s_wp.store(wp + 1, rel);
  if (full && sh.s_rp.compare_exchange_strong(rp, rp + 1, std::memory_order_acq_rel, rlx)) {
    const u64 old = sh.s_slot[rp % 2].load(rlx); // safe overflow: the oldest comes back
    flag(sh.used[old], false);
    if (local_sub(l.refcnt[old], 1) == 1) {
      pool_touch(l);
      l.free_[l.nfree++] = old;
    }
  }
  local_add(l.refcnt[v], 1); // borrowed by the connection
  if (local_sub(l.refcnt[v], 1) == 1) { // the loan's own reference is dropped
    pool_touch(l);
    l.free_[l.nfree++] = v;
  }
  local_sub(l.loan_counter, 1);
}
bool ice_receive(IceShared &sh, u64 &v) {
  u64 w, r;
  do { // has_data(): a consistent snapshot of both positions
    w = sh.s_wp.load(rlx);
    r = sh.s_rp.load(rlx);
  } while (w != sh.s_wp.load(rlx) || r != sh.s_rp.load(rlx));
  if (w == r)
    return false;
  u64 rp = sh.s_rp.load(rlx); // pop()
  if (rp == sh.s_wp.load(acq))
    return false;
  v = sh.s_slot[rp % 2].load(rlx);
  if (g_pop_cas)
    sh.s_rp.compare_exchange_strong(rp, rp + 1, rlx, acq);
  else
    sh.s_rp.store(rp + 1, rel);
  return true;
}
void ice_release(IceShared &sh, u64 v) {
  const u64 wp = sh.c_wp.load(rlx);
  const u64 rp = sh.c_rp.load(acq);
  if (wp == rp + 4)
    std::abort();
  sh.c_slot[wp % 4].store(v, rlx);
  sh.c_wp.store(wp + 1, rel);
}

// ---- zc::direct: the publisher's channel and the subscriber's block -----------
constexpr u16 kRing = 32;
constexpr unsigned kGrant = 32, kReapBatch = 8, kPool = 64;
struct Desc {
  u64 addr;
  u32 len;
  u16 flags;
  u16 tag;
};
struct UsedElem {
  u16 id;
  u16 tag;
  u32 len;
};
struct ZcPublisherChannel { // written by the publisher only
  alignas(64) std::atomic<u64> status;
  alignas(64) std::atomic<u32> wake;
  alignas(64) std::atomic<u64> dropped;
  alignas(64) Desc desc[kRing];
  alignas(64) std::atomic<u16> avail_flags;
  std::atomic<u16> avail_idx;
  u16 avail_ring[kRing];
};
struct ZcSubscriberBlock { // written by the subscriber only
  alignas(64) std::atomic<u32> join_epoch;
  std::atomic<u32> leave_epoch;
  alignas(64) std::atomic<u32> sleeping;
  alignas(64) std::atomic<u16> used_flags;
  std::atomic<u16> used_idx;
  UsedElem used_ring[kRing];
};
struct alignas(64) ZcPublisherLocal {
  u16 free_desc[kRing];
  u16 nfree = kRing;
  u16 aidx = 0, last_used = 0;
  unsigned held = 0;
  u32 free_buf[kPool];
  unsigned nbuf = kPool;
};
struct alignas(64) ZcSubscriberLocal {
  u16 last_avail = 0, uidx = 0;
};
template <class T> T load_once(const T &src) { // as zc's word-wise copy
  T t;
  std::memcpy(&t, &src, sizeof t);
  return t;
}

u32 zc_loan(ZcPublisherChannel &, ZcSubscriberBlock &sb, ZcPublisherLocal &l) {
  if (!g_zc_reap_send && l.held >= kReapBatch) { // collect_returns
    const u16 widx = sb.used_idx.load(acq);
    for (; l.last_used != widx; ++l.last_used) {
      const UsedElem e = load_once(sb.used_ring[l.last_used & (kRing - 1)]);
      l.free_desc[l.nfree++] = e.id;
      l.free_buf[l.nbuf++] = e.len;
      --l.held;
    }
  }
  (void)sb.leave_epoch.load(acq);
  return l.free_buf[--l.nbuf];
}
void zc_collect(ZcSubscriberBlock &sb, ZcPublisherLocal &l) {
  const u16 widx = sb.used_idx.load(acq);
  for (; l.last_used != widx; ++l.last_used) {
    const UsedElem e = load_once(sb.used_ring[l.last_used & (kRing - 1)]);
    l.free_desc[l.nfree++] = e.id;
    l.free_buf[l.nbuf++] = e.len;
    --l.held;
  }
}
void zc_publish(ZcPublisherChannel &pc, ZcSubscriberBlock &sb, ZcPublisherLocal &l, u32 buf) {
  if (g_zc_reap_send)
    zc_collect(sb, l);
  if (g_zc_index && static_cast<u16>(l.aidx - pc.avail_flags.load(acq)) >= kRing)
    std::abort(); // full: what a queue push checks with the consumer's index
  if (l.held >= kGrant)
    std::abort();
  const u16 d = l.free_desc[--l.nfree];
  pc.desc[d] = Desc{u64{buf} * 4096, 64, 0, 0};
  pc.avail_ring[l.aidx & (kRing - 1)] = d;
  pc.avail_idx.store(++l.aidx, rel);
  ++l.held;
}
bool zc_take(ZcPublisherChannel &pc, ZcSubscriberLocal &l, u16 &id, Desc &d) {
  const u16 widx = pc.avail_idx.load(acq);
  if (widx == l.last_avail) {
    (void)pc.status.load(acq); // refresh(): one load while serving
    return false;
  }
  id = load_once(pc.avail_ring[l.last_avail & (kRing - 1)]);
  ++l.last_avail;
  d = load_once(pc.desc[id]);
  if (g_zc_index)
    pc.avail_flags.store(l.last_avail, rel); // the consumer's index, in the publisher's line
  return true;
}
void zc_release(ZcSubscriberBlock &sb, ZcSubscriberLocal &l, u16 id, u32 buf) {
  sb.used_ring[l.uidx & (kRing - 1)] = UsedElem{id, 0, buf};
  sb.used_idx.store(++l.uidx, rel);
}

// ---- iceoryx2's loop --------------------------------------------------------------
//   A: loan; repeat { send; loan; wait for B's sample, release it }
//   B: repeat { loan; wait for A's sample, release it; send }
template <class Proto> double pingpong(int cpu_a, int cpu_b, u64 iters) {
  pin(cpu_a);
  typename Proto::Shared a2b, b2a;
  Proto::make(a2b);
  Proto::make(b2a);
  const u64 warm = iters / 10;
  alignas(64) std::atomic<int> go{0};
  std::thread tb([&go, &a2b, &b2a, cpu_b, rounds = warm + iters] { // copies: no line shared with A
    pin(cpu_b);
    typename Proto::Sender snd(b2a);
    typename Proto::Receiver rcv(a2b);
    go.store(1, rel);
    for (u64 i = 0; i < rounds; ++i) {
      auto s = snd.loan();
      while (!rcv.take_and_release()) {
      }
      snd.send(s);
    }
  });
  typename Proto::Sender snd(a2b);
  typename Proto::Receiver rcv(b2a);
  while (go.load(acq) == 0) {
  }
  alignas(64) auto s = snd.loan();
  auto round = [&] {
    snd.send(s);
    s = snd.loan();
    while (!rcv.take_and_release()) {
    }
  };
  for (u64 i = 0; i < warm; ++i)
    round();
  const auto t0 = std::chrono::steady_clock::now();
  for (u64 i = 0; i < iters; ++i)
    round();
  const double ns = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - t0).count();
  tb.join();
  return ns / (2.0 * static_cast<double>(iters));
}

struct Ice {
  using Shared = IceShared *;
  static void make(Shared &s) { s = page_new<IceShared>(); }
  struct Sender {
    IceShared &sh;
    IcePublisherLocal l{};
    explicit Sender(Shared s) : sh(*s) {
      for (u64 i = 0; i < 8; ++i)
        l.free_[l.nfree++] = i;
    }
    u64 loan() { return ice_loan(sh, l); }
    void send(u64 v) { ice_send(sh, l, v); }
  };
  struct Receiver {
    IceShared &sh;
    explicit Receiver(Shared s) : sh(*s) {}
    bool take_and_release() {
      u64 v;
      if (!ice_receive(sh, v))
        return false;
      ice_release(sh, v);
      return true;
    }
  };
};

struct Zc {
  struct Shared {
    ZcPublisherChannel *pc;
    ZcSubscriberBlock *sb;
  };
  static void make(Shared &s) {
    s.pc = page_new<ZcPublisherChannel>();
    s.sb = page_new<ZcSubscriberBlock>();
  }
  struct Sender {
    Shared sh;
    ZcPublisherLocal l{};
    explicit Sender(Shared s) : sh(s) {
      for (u16 i = 0; i < kRing; ++i)
        l.free_desc[i] = static_cast<u16>(kRing - 1 - i);
      for (u32 i = 0; i < kPool; ++i)
        l.free_buf[i] = i;
    }
    u32 loan() { return zc_loan(*sh.pc, *sh.sb, l); }
    void send(u32 buf) { zc_publish(*sh.pc, *sh.sb, l, buf); }
  };
  struct Receiver {
    Shared sh;
    ZcSubscriberLocal l{};
    explicit Receiver(Shared s) : sh(s) {}
    bool take_and_release() {
      u16 id;
      Desc d;
      if (!zc_take(*sh.pc, l, id, d))
        return false;
      zc_release(*sh.sb, l, id, static_cast<u32>(d.addr / 4096));
      return true;
    }
  };
};

int main(int argc, char **argv) {
  if (argc < 5) {
    std::fprintf(stderr, "usage: replay_protocols MODE CPU_A CPU_B ITERS\n");
    return 2;
  }
  const std::string mode = argv[1];
  const int a = std::atoi(argv[2]), b = std::atoi(argv[3]);
  const u64 iters = std::strtoull(argv[4], nullptr, 10);
  double ns;
  if (mode.rfind("zc", 0) == 0) {
    g_zc_index = mode == "zc-index" || mode == "zc-both";
    g_zc_reap_send = mode == "zc-reap" || mode == "zc-both";
    ns = pingpong<Zc>(a, b, iters);
  } else {
    g_reclaim_in_send = mode != "ice-norecl";
    g_local_rmw = mode != "ice-nolocal" && mode != "ice-plain";
    g_pop_cas = mode != "ice-nocas" && mode != "ice-plain";
    ns = pingpong<Ice>(a, b, iters);
  }
  std::printf("bench=replay mode=%s half_rtt_mean_ns=%.1f\n", mode.c_str(), ns);
  return 0;
}
