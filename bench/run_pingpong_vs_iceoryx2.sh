#!/usr/bin/env bash
# Runs the same ping-pong benchmark on zc and on iceoryx2 and prints one comparison table.
#
#   bench/run_pingpong_vs_iceoryx2.sh            # from the project root, installs/builds what is missing
#
# Environment (all optional):
#   ICEORYX2_DIR   where to clone iceoryx2           (default: $HOME/iceoryx2)
#   ICEORYX2_REF   tag, branch or commit to build    (default: v0.10.1, a release: reproducible)
#   SIZES          payload sizes in bytes            (default: "16 64 1024 4096"; zc buffers are 4096 B)
#   ITERS          round trips per run               (default: 1000000)
#   REPS           repetitions, median is reported   (default: 3)
#   CPU_A, CPU_B   cores for the two participants    (default: 0 and 1; two quiet cores of one socket)
#   ZC_MODES       zc modes to run                   (default: "direct")
#
# Both sides busy-wait, so run it on a quiet machine. Both benchmarks run the same loop (each side
# loans its next sample before it waits for the other's), leave the payload untouched and report
# elapsed / (2 * iterations). iceoryx2's two participants are threads of one process, zc's are two
# processes; that makes no measurable difference. iceoryx2 is built with cargo --release (LTO, no
# debug assertions), zc with -O2 -DNDEBUG. One discarded run of each warms the cores up first (on
# a powersave governor they take seconds to reach full clock), and the order alternates per run.
# Each run also measures the hardware floor (bench_floor: one cache line passed between the same two
# cores, no protocol). Nanoseconds differ between machines; multiples of the floor much less so.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LIBZC="$(cd "$HERE/.." && pwd)"
ICEORYX2_DIR="${ICEORYX2_DIR:-$HOME/iceoryx2}"
ICEORYX2_REF="${ICEORYX2_REF:-v0.10.1}"
SIZES="${SIZES:-16 64 1024 4096}"
ITERS="${ITERS:-1000000}"
REPS="${REPS:-3}"
CPU_A="${CPU_A:-0}"
CPU_B="${CPU_B:-1}"
ZC_MODES="${ZC_MODES:-direct}"
OUT="${OUT:-$(mktemp -d)}"
mkdir -p "$OUT"

log() { printf '\n== %s\n' "$*" >&2; }

# 1. Rust toolchain -----------------------------------------------------------------------------------
if ! command -v cargo >/dev/null 2>&1; then
  if [ -x "$HOME/.cargo/bin/cargo" ]; then
    export PATH="$HOME/.cargo/bin:$PATH"
  else
    log "installing the Rust toolchain with rustup (minimal profile)"
    curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable >&2
    export PATH="$HOME/.cargo/bin:$PATH"
  fi
fi
cargo --version >&2

# 2. iceoryx2 benchmark -------------------------------------------------------------------------------
if [ ! -d "$ICEORYX2_DIR/.git" ]; then
  log "cloning iceoryx2 ($ICEORYX2_REF)"
  git clone --depth 1 --branch "$ICEORYX2_REF" https://github.com/eclipse-iceoryx/iceoryx2 "$ICEORYX2_DIR" >&2 ||
    { git clone https://github.com/eclipse-iceoryx/iceoryx2 "$ICEORYX2_DIR" >&2 && git -C "$ICEORYX2_DIR" checkout "$ICEORYX2_REF" >&2; }
fi
log "building benchmark-publish-subscribe (release)"
(cd "$ICEORYX2_DIR" && cargo build --release --bin benchmark-publish-subscribe >&2)
ICE_BIN="$ICEORYX2_DIR/target/release/benchmark-publish-subscribe"
[ -x "$ICE_BIN" ] || { echo "iceoryx2 benchmark binary not found at $ICE_BIN" >&2; exit 1; }
ICE_REV="$(git -C "$ICEORYX2_DIR" rev-parse --short HEAD)"

# 3. zc benchmark -------------------------------------------------------------------------------------
log "building bench_ipc and bench_floor"
ZC_BIN="$OUT/bench_ipc"
FLOOR_BIN="$OUT/bench_floor"
g++ -std=c++17 -O2 -DNDEBUG -I"$LIBZC/include" "$LIBZC/bench/bench_ipc.cpp" -o "$ZC_BIN" -lrt -pthread
g++ -std=c++17 -O2 -DNDEBUG "$LIBZC/bench/bench_floor.cpp" -o "$FLOOR_BIN" -pthread

# 4. Runs ---------------------------------------------------------------------------------------------
run_iceoryx2() { # size
  "$ICE_BIN" --bench-ipc --payload-size "$1" --iterations "$ITERS" \
    --cpu-core-participant-1 "$CPU_A" --cpu-core-participant-2 "$CPU_B" 2>&1
}
run_zc() { # size mode
  "$ZC_BIN" --pingpong --mode "$2" --size "$1" --iters "$ITERS" --cpu-pub "$CPU_A" --cpu-sub "$CPU_B"
}
record_iceoryx2() { # size; the first line is ipc::Service (single-threaded), the second ipc_threadsafe::Service
  run_iceoryx2 "$1" | tee -a "$OUT/iceoryx2.log" | python3 -c '
import re, sys
size = sys.argv[1]
for line in sys.stdin:
    m = re.search(r"(\S+)\s*:::.*Latency: (\d+) ns", line)
    if m:
        impl = "iceoryx2 " + ("ipc_threadsafe" if "threadsafe" in m.group(1) else "ipc")
        print(f"{impl}\t{size}\t{m.group(2)}")
' "$1" >>"$OUT/results.tsv"
}
record_zc() { # size
  for mode in $ZC_MODES; do
    run_zc "$1" "$mode" | tee -a "$OUT/zc.log" | python3 -c '
import re, sys
size, mode = sys.argv[1], sys.argv[2]
for line in sys.stdin:
    m = re.search(r"half_rtt_mean_ns=([\d.]+)", line)
    if m:
        print(f"zc {mode}\t{size}\t{float(m.group(1)):.0f}")
' "$1" "$mode" >>"$OUT/results.tsv"
  done
}
record_floor() { # size; the floor does not depend on it, but is measured with every run
  "$FLOOR_BIN" --cpu-a "$CPU_A" --cpu-b "$CPU_B" --iters "$ITERS" | tee -a "$OUT/floor.log" | python3 -c '
import re, sys
for line in sys.stdin:
    m = re.search(r"half_rtt_mean_ns=([\d.]+)", line)
    if m:
        print(f"hardware floor\t{sys.argv[1]}\t{float(m.group(1)):.0f}")
' "$1" >>"$OUT/results.tsv"
}

log "warming up (discarded)"
first_size="${SIZES%% *}"
run_iceoryx2 "$first_size" >/dev/null
run_zc "$first_size" direct >/dev/null

: >"$OUT/results.tsv"   # impl <tab> size <tab> mean half-RTT ns
for size in $SIZES; do
  for rep in $(seq "$REPS"); do
    log "payload $size B, repetition $rep/$REPS"
    if [ $((rep % 2)) -eq 1 ]; then
      record_iceoryx2 "$size"; record_zc "$size"; record_floor "$size"
    else
      record_floor "$size"; record_zc "$size"; record_iceoryx2 "$size"
    fi
  done
done

# 5. Table --------------------------------------------------------------------------------------------
python3 - "$OUT/results.tsv" "$ICE_REV" "$ITERS" "$REPS" "$CPU_A" "$CPU_B" <<'PY'
import collections, statistics, sys
path, rev, iters, reps, a, b = sys.argv[1:7]
data = collections.defaultdict(list)
order, sizes = [], []
for line in open(path):
    impl, size, ns = line.rstrip("\n").split("\t")
    data[(impl, int(size))].append(float(ns))
    if impl not in order: order.append(impl)
    if int(size) not in sizes: sizes.append(int(size))
print(f"\nMean half round trip in ns, median of {reps} runs of {iters} round trips, cores {a} and {b}, iceoryx2 @ {rev}\n")
print("| implementation | " + " | ".join(f"{s} B" for s in sizes) + " |")
print("|---|" + "---:|" * len(sizes))
for impl in order:
    cells = [f"{statistics.median(data[(impl, s)]):.0f}" if data.get((impl, s)) else "-" for s in sizes]
    print(f"| {impl} | " + " | ".join(cells) + " |")
floor = {s: statistics.median(data[("hardware floor", s)]) for s in sizes if data.get(("hardware floor", s))}
if floor:
    print("\nThe same as multiples of the hardware floor, which other machines can be compared by:\n")
    print("| implementation | " + " | ".join(f"{s} B" for s in sizes) + " |")
    print("|---|" + "---:|" * len(sizes))
    for impl in order:
        if impl != "hardware floor":
            cells = [f"{statistics.median(data[(impl, s)]) / floor[s]:.1f}x" if data.get((impl, s)) and s in floor else "-"
                     for s in sizes]
            print(f"| {impl} | " + " | ".join(cells) + " |")
PY
echo "raw logs: $OUT" >&2
