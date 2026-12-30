#!/usr/bin/env python3
"""Two processes that exchange 20 small types and 2 images, with zc and with iceoryx2.

Runs bench_two_processes (tests/ledger_v2) and iceoryx2_two_processes (analysis/iceoryx2, plain Rust) in
turns and prints tables. bench/bench_two_processes.cpp says what is measured. Build both first: the
commands are in tests/ledger_v2/CMakeLists.txt and at the top of iceoryx2_two_processes.rs. Run it with
nothing else going on.

  bench/run_two_processes.py --zc build/ledger_v2 \\
      --iceoryx2 ~/iceoryx2/target/release/iceoryx2_two_processes
"""
import argparse
import collections
import pathlib
import statistics
import subprocess

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--zc", required=True, type=pathlib.Path, help="the folder with bench_two_processes_v1 and _v2")
ap.add_argument("--iceoryx2", required=True)
ap.add_argument("--reps", type=int, default=3)
ap.add_argument("--seconds", default="2")
ap.add_argument("--cpus", default="0,1,3,4", help="writer and reader of sensors, writer and reader of planner")
args = ap.parse_args()


def zc(version, how):
    return [args.zc / f"bench_two_processes_{version}", how, "--cpus", args.cpus, "--seconds", args.seconds]


def iceoryx2(how):
    return [args.iceoryx2, how, args.cpus, args.seconds]


work = [make(how) for how in ("exchange", "frames") * 3 for make in (lambda h: zc("v1", h), lambda h: zc("v2", h), iceoryx2)]
rates = [zc("v1", "poll"), zc("v2", "poll"), iceoryx2("poll"), zc("v2", "set"), iceoryx2("set"), iceoryx2("event")]

types = set()
cost = collections.defaultdict(list)  # (how, impl) -> ns per sample
cpu = collections.defaultdict(list)  # (how, impl, process, thread) -> %
delays = collections.defaultdict(list)  # (how, impl, size) -> ns, both processes and all rounds
small = collections.defaultdict(list)  # (how, impl, process that reads) -> ns
lost = collections.Counter()
for rep in range(args.reps):
    commands = work + rates
    for command in commands if rep % 2 == 0 else reversed(commands):
        out = subprocess.run(command, check=True, capture_output=True, text=True, timeout=60).stdout
        for line in out.splitlines():
            f = dict(word.split("=", 1) for word in line.split())
            if f["bench"] == "types":
                types.add(f["bytes"])
            elif f["bench"] == "exchange":
                cost[f["how"], f["impl"]].append(float(f["sample_ns"]))
            elif f["bench"] == "rates":
                for thread in ("writer", "reader"):
                    cpu[f["how"], f["impl"], f["process"], thread].append(float(f[f"{thread}_cpu_percent"]))
                lost[f["how"], f["impl"]] += int(f["lost"])
                process = f["process"]  # its delays follow
                assert f["bad"] == "0", f"damaged samples: {command}"
            else:
                ns = [int(d) for d in f["ns"].split(",") if d]
                delays[f["how"], f["impl"], f["size"]] += ns
                if f["size"] == "small":
                    small[f["how"], f["impl"], process] += ns
assert len(types) == 1, f"the types differ: {types}"

sizes = [int(b) for b in types.pop().split(",")]
print(f"{len(sizes)} types, {sum(s for s in sizes if s < 10**6):,} bytes in the small ones and "
      f"{sum(s for s in sizes if s > 10**6):,} in the images; {args.reps} rounds, cores {args.cpus}\n")

print("As fast as possible, one of each type there and back. Median (lowest to highest) per sample:\n")
print("| library | images: head only | images: all pixels |\n|---|---:|---:|")
for impl in sorted({impl for _, impl in cost}, reverse=True):
    cell = [f"{statistics.median(v) / scale:.{digits}f} ({min(v) / scale:.{digits}f} to {max(v) / scale:.{digits}f}) {unit}"
            for v, scale, digits, unit in ((cost["exchange", impl], 1, 0, "ns"), (cost["frames", impl], 1000, 1, "us"))]
    print(f"| {impl} | {cell[0]} | {cell[1]} |")

print("\nEvery type at its own rate. Delay from before publish() to after take(), one reading of the clock included.\n"
      "Only planner reads images: the small samples that waited over 100 us met one. Its p99 would lie at the\n"
      "edge of those and jump from run to run.\n")
print("| reader | library | small p50 | small p99, sensors | small over 100 us, planner | camera p50 | depth p50 | sensors writes / reads | planner writes / reads | lost |")
print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
for how, impl in lost:
    def us(v, q):
        v = sorted(v)
        return f"{v[int(q * (len(v) - 1))] / 1000:.1f} us"
    met_an_image = small[how, impl, "planner"]
    met_an_image = f"{100 * sum(d > 100_000 for d in met_an_image) / len(met_an_image):.1f}%"
    def load(process):
        return " / ".join(f"{statistics.median(cpu[how, impl, process, t]):.1f}%" for t in ("writer", "reader"))
    print(f"| {how} | {impl} | {us(delays[how, impl, 'small'], .5)} | {us(small[how, impl, 'sensors'], .99)} "
          f"| {met_an_image} | {us(delays[how, impl, 'camera'], .5)} | {us(delays[how, impl, 'depth'], .5)} "
          f"| {load('sensors')} | {load('planner')} | {lost[how, impl]} of {sum(len(delays[how, impl, s]) for s in ('small', 'camera', 'depth')):,} |")
