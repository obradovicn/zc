#!/usr/bin/env python3
"""zc on BufferLedger (v1), zc on BufferLedgerV2 (v2) and iceoryx2, side by side. Prints markdown tables.

usage: run_ledgers_vs_iceoryx2.py [--build build/ledger_v2] [--iceoryx2 ~/iceoryx2] [--reps 9]
                                  [--cpus 0,1,2,3] [--skip-build]

  one thread   loan, publish, take, release on one core     zc_cost, iceoryx2_cost
  ping-pong    half a round trip between two cores          bench_ipc --pingpong, benchmark-publish-subscribe
  threads      publisher and 1 to 3 subscribers, lossless   bench_threads, iceoryx2_threads

iceoryx2 is a clone of v0.10.1 (git clone --depth 1 --branch v0.10.1 https://github.com/eclipse-iceoryx/iceoryx2);
building it needs Rust 1.89 or later as `cargo`. Nothing is downloaded or installed here, except by cargo. The two
programs in analysis/iceoryx2 are copied into the clone.

Every round runs all of them once, in rotating order, one at a time: use a quiet machine and CPUs that are
different cores. The tables show the median of the rounds and, in brackets, the middle half.
"""
import argparse, collections, pathlib, re, shutil, statistics, subprocess, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--build", type=pathlib.Path, default=ROOT / "build/ledger_v2")
ap.add_argument("--iceoryx2", type=pathlib.Path, default=pathlib.Path.home() / "iceoryx2")
ap.add_argument("--reps", type=int, default=9)
ap.add_argument("--cpus", default="0,1,2,3")
ap.add_argument("--skip-build", action="store_true")
args = ap.parse_args()
cpu = args.cpus.split(",")
if len(cpu) != 4 or args.reps < 1:
    sys.exit("needs four --cpus and at least one round")

ice = args.iceoryx2 / "target/release"
if not args.skip_build:
    if not (args.iceoryx2 / "benchmarks/publish-subscribe").is_dir():
        sys.exit(f"no iceoryx2 at {args.iceoryx2}; see --help")
    bins = args.iceoryx2 / "benchmarks/publish-subscribe/src/bin"
    bins.mkdir(exist_ok=True)
    for name in ("iceoryx2_cost", "iceoryx2_threads"):
        shutil.copy(ROOT / f"analysis/iceoryx2/{name}.rs", bins)
    subprocess.run(["cmake", "-S", ROOT / "tests/ledger_v2", "-B", args.build], check=True, stdout=sys.stderr)
    subprocess.run(["cmake", "--build", args.build, "--parallel"], check=True, stdout=sys.stderr)
    subprocess.run(["cargo", "build", "--release", "--bin", "benchmark-publish-subscribe", "--bin", "iceoryx2_cost",
                    "--bin", "iceoryx2_threads"], cwd=args.iceoryx2, check=True)

ITERS, SAMPLES = "400000", "500000"


def zc(ledger):
    b = args.build
    return [
        ("one thread", ["taskset", "-c", cpu[0], b / f"zc_cost_{ledger}", SAMPLES, "3"], r"ns_per_sample=([\d.]+)"),
        ("ping-pong", [b / f"bench_ipc_{ledger}", "--pingpong", "--size", "64", "--iters", ITERS, "--cpu-pub", cpu[0],
                       "--cpu-sub", cpu[1]], r"half_rtt_mean_ns=([\d.]+)"),
        ("threads", [b / f"bench_threads_{ledger}", "--cpus", args.cpus, "--samples", SAMPLES], None),
    ]


programs = {
    "zc, ledger v1": zc("v1"),
    "zc, ledger v2": zc("v2"),
    "iceoryx2": [
        ("one thread", ["taskset", "-c", cpu[0], ice / "iceoryx2_cost", SAMPLES, "3"], r"ns_per_sample=([\d.]+)"),
        # its first line is ipc::Service; the second, ipc_threadsafe::Service, has no counterpart here
        ("ping-pong", [ice / "benchmark-publish-subscribe", "--bench-ipc", "--payload-size", "64", "--iterations",
                       ITERS, "--cpu-core-participant-1", cpu[0], "--cpu-core-participant-2", cpu[1]],
         r"Latency: (\d+) ns"),
        ("threads", [ice / "iceoryx2_threads", args.cpus, SAMPLES], None),
    ],
}

results = collections.defaultdict(list)  # (column, program) -> ns
names = list(programs)
for rep in range(-1, args.reps):  # one round to warm up
    order = names[rep % 3:] + names[:rep % 3]
    for step in range(3):
        for name in order:
            column, cmd, pattern = programs[name][step]
            run = subprocess.run([str(c) for c in cmd], capture_output=True, text=True, timeout=60)
            if run.returncode != 0:
                sys.exit(f"{cmd[0]} failed:\n{run.stdout}{run.stderr}")
            found = ([(column, re.search(pattern, run.stdout)[1])] if pattern else
                     [(f"{n} sub", ns) for n, ns in re.findall(r"subs=(\d).*ns_per_sample=([\d.]+)", run.stdout)])
            if rep >= 0:
                for col, ns in found:
                    results[col, name].append(float(ns))

columns = list(dict.fromkeys(col for col, _ in results))


def cell(values):
    q = statistics.quantiles(values, n=4) if len(values) > 1 else values * 3
    return f"{statistics.median(values):.0f} [{q[0]:.0f}-{q[2]:.0f}]"


print(f"\nns, median of {args.reps} rounds [middle half], cores {args.cpus}, 64 B samples\n")
print("| | " + " | ".join(columns) + " |\n|---|" + "---:|" * len(columns))
for name in names:
    print(f"| {name} | " + " | ".join(cell(results[c, name]) for c in columns) + " |")
