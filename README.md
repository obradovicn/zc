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
| `include/zc/direct/` | the library, in seven units (below) |
| `include/zc/core/` | three small shared headers: `Mask`/`kNone`, `IndexRing`, the split-ring wire structs |
| `include/zc/idl/` | `zc::idl`, the IDL layer: what the code zidl generates is built from; a user of `zc::direct` |
| `tools/zidl/` | zidl, the IDL compiler (Lua 5.4), and its tests |
| `cmake/zidl.cmake` | finds or builds Lua 5.4; `zc_idl_generate()` |
| `tests/` | unit and process tests, mirroring the units (`tests/direct/<unit>/`); `tests/idl/`; a compile-fail test |
| `examples/` | threads, processes; `examples/idl/`: the IDL's example; `examples/mvp/`: one program per documented use case |
| `bench/` | `bench_direct`, `bench_ipc`, `bench_floor`; a script that compares with iceoryx2 |
| `analysis/` | the iceoryx2 comparison experiments |

### Units of `include/zc/direct/`

A unit includes only the ones above it.

| Unit | Contents |
|---|---|
| `common/` | attributes, hashing, the misuse policy, `IntrusiveList` |
| `posix/` | memfd, futex, pages, unix-socket helpers |
| `config/` | the Config contract, `Traits`, topic naming rules |
| `memory/` | the shared objects (`Layout`), their words |
| `control/` | `Membership`, `Subscription`, states, `Rendezvous`, `ProofOfDeath` |
| `communication/` | `Publisher`, `Subscriber`, rings, `BufferLedger`, `SlotTx`, `WakeProtocol` |
| `rendezvous/` | `LocalDomain` (threads); `TopicServer` / `TopicClient` (processes) |

## Use

```cmake
add_subdirectory(zec_direct)
target_link_libraries(my_app PRIVATE zc::direct)
```

```cpp
#include "zc/direct/direct.hpp"                    // threads
#include "zc/direct/rendezvous/topic_server.hpp"   // processes: publisher side
#include "zc/direct/rendezvous/topic_client.hpp"   // processes: subscriber side
```

See `examples/` and the Config contract in `include/zc/direct/config/config.hpp`.

## The IDL layer

A spec tree in Lua says what the data is (models), how it is laid out when plain C is not the layout
wanted (representations), how it travels (transports), what each app publishes and subscribes to (one
`io.lua` per app), and how a vehicle variant puts them together (deployments: channels, and processes
with their integrity and uid). zidl checks all of it together, reports what each deployment needs, and
generates per process a class `Io` of `zc::idl::Writer`s and `Reader`s, which use `zc::direct` as any
application does. `examples/idl/` is a complete spec tree, with two programs built from it.

```cmake
zc_idl_generate(two_apps ROOT examples/idl DEPLOYMENT two_apps)   # into the build tree
target_link_libraries(lidar_driver PRIVATE two_apps)               # brings zc::idl
```

```cpp
#include "lidar_driver/io.hpp"   // generated: lidar_driver::Io, its views, the deployment's channels
```

```sh
lua5.4 tools/zidl/zidl.lua examples/idl sizing two_apps   # also: check, flow, layout, cost, impact, show
```

zidl needs Lua 5.4. CMake finds one (`-DZC_LUA=<path>` names it), or downloads Lua's sources and
builds it (`ZC_FETCH_LUA`, on in a top-level build). Without Lua the library builds as before, and
the IDL's tests and examples are skipped. SOME/IP, gRPC and UDP transports, and the protobuf and
SOME/IP representations, are placeholders: zidl checks them and generates no code for them yet.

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
