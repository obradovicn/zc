# zec_direct

Zero-copy publish/subscribe over shared memory, **without a hub**: `zc::direct`.

The publisher owns the sample buffers and keeps every piece of bookkeeping in its own
process memory. Subscribers read samples in place, through read-only mappings, and give them
back through a ring they alone write. Through the mappings it is given, no party can write
anything another party trusts unchecked, so a faulty subscriber can cut off only itself. (The
shared objects are not yet write-sealed, so this does not hold against a deliberately
malicious process: see Limits in the [documentation](https://obradovicn.github.io/zec_docs).)
Delivery is either **queue** (every sample, in order) or **latest** (a slow subscriber always
gets the newest sample, without blocking anybody).

Header only, C++17, Linux (memfd, futex, pidfd, `SCM_RIGHTS`).

## Layout

| Path | Contents |
|---|---|
| `include/zc/direct/` | the library, in eight units (below) |
| `include/zc/core/` | three small shared headers: `Mask`/`kNone`, `IndexRing`, the split-ring wire structs |
| `tools/zidl/`, `idl/` | the IDL generator and an example (`demo.zidl` and its generated header) |
| `tests/` | unit and process tests, mirroring the units (`tests/direct/<unit>/`); a compile-fail test |
| `examples/` | threads, processes, typed samples; `examples/mvp/`: one program per documented use case |
| `bench/` | `bench_direct`, `bench_ipc`, `bench_floor`; a script that compares with iceoryx2 |
| `analysis/` | the iceoryx2 comparison experiments |

### Units of `include/zc/direct/`

A unit includes only the ones above it.

| Unit | Contents |
|---|---|
| `common/` | attributes, hashing, the misuse policy, `IntrusiveList` |
| `posix/` | memfd, futex, pages, unix-socket helpers |
| `config/` | the Config contract, `Traits`, topic naming rules |
| `memory/` | the shared objects (`Layout`), their words, `Arena` |
| `control/` | `Membership`, `Subscription`, states, `Rendezvous`, `ProofOfDeath` |
| `communication/` | `Publisher`, `Subscriber`, rings, `BufferLedger`, `ChannelTx`, `WakeProtocol` |
| `rendezvous/` | `LocalDomain` (threads); `TopicServer` / `TopicClient` (processes) |
| `typed/` | `TypedPublisher` / `TypedSubscriber` for IDL topics |

## Use

```cmake
add_subdirectory(zec_direct)
target_link_libraries(my_app PRIVATE zc::direct)
```

```cpp
#include "zc/direct/direct.hpp"                    // threads, typed topics
#include "zc/direct/rendezvous/topic_server.hpp"   // processes: publisher side
#include "zc/direct/rendezvous/topic_client.hpp"   // processes: subscriber side
```

See `examples/` and the Config contract in `include/zc/direct/config/config.hpp`.

## Build and test

```sh
cmake -S . -B build && cmake --build build -j && ctest --test-dir build
cmake -S . -B build-asan -DZC_SANITIZE=address   # or thread (run it with ASLR off: setarch -R)
cmake -S . -B build-rel -DCMAKE_BUILD_TYPE=Release -DZC_BUILD_BENCH=ON
```

The layout of the shared objects is pinned by `tests/direct/memory/test_layout.cpp`: it must
not change by accident, because processes built apart share it.

## Documentation

The documentation lives in its own repository, [zec_docs](https://github.com/obradovicn/zec_docs),
and is published at <https://obradovicn.github.io/zec_docs>:

- `index.html`: every use case with a runnable program, block and sequence diagrams you can click
  through, the complete API reference, the IDL, and a comparison with iceoryx2 and other libraries;
- `zc_direct.html`: the design internals: protocols, bookkeeping, performance experiments;
- `kb/`: a knowledge base of the design, its decisions, measurements and open issues.

Both pages are generated from this repository's sources. Check out zec_docs next to this
repository (`zec_direct/` and `zec_docs/` side by side), and run its generators after changing
code that the documentation shows: they fail when a public declaration is undocumented, when a
snippet no longer matches the code, or, with `--check`, when a page is stale.

## Style

`.clang-format` (LLVM base, 100 columns) is the style of record.
