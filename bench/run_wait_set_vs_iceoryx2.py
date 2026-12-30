#!/usr/bin/env python3
"""zc's WaitSet next to iceoryx2's: a node that reads several topics.

Runs bench_wait_set (tests/ledger_v2) and iceoryx2_wait_set (analysis/iceoryx2) in turns and prints
the median of all rounds. Build both first: the command is at the top of each source file.

  bench/run_wait_set_vs_iceoryx2.py --zc build/ledger_v2/bench_wait_set \\
      --iceoryx2 ~/iceoryx2/target/release/iceoryx2_wait_set
"""
import argparse
import collections
import re
import statistics
import subprocess

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--zc", required=True)
ap.add_argument("--iceoryx2", required=True)
ap.add_argument("--reps", type=int, default=5)
ap.add_argument("--cpus", default="0,1", help="the publishers' core, the node's core")
args = ap.parse_args()

commands = [[args.zc, "--cpus", args.cpus], [args.iceoryx2, args.cpus]]
rows = collections.defaultdict(lambda: collections.defaultdict(list))
for rep in range(args.reps):
    for command in commands if rep % 2 == 0 else reversed(commands):
        out = subprocess.run(command, check=True, capture_output=True, text=True, timeout=120).stdout
        for line in out.splitlines():
            f = dict(re.findall(r"(\w+)=\s*([\w.]+)", line))
            key = (f["bench"], int(f["topics"]), int(f.get("period_us", 0)), f.get("how", "call"), f["impl"])
            for name, value in f.items():
                if name.endswith(("_us", "_ns", "_percent", "dropped")) and name != "period_us":
                    rows[key][name].append(float(value))

print(f"median of {args.reps} rounds, cores {args.cpus}; delays include one reading of the clock\n")
print("| topics | a sample every | how | library | delay p50 | delay p99 | publish | node's CPU | dropped |")
print("|---:|---:|---|---|---:|---:|---:|---:|---:|")
for (bench, topics, period, how, impl), v in sorted(rows.items()):
    if bench == "wait":
        m = {name: statistics.median(values) for name, values in v.items()}
        print(f"| {topics} | {period} us | {how} | {impl} | {m['latency_p50_us']:.1f} us | {m['latency_p99_us']:.1f} us "
              f"| {m['publish_p50_us']:.1f} us | {m['cpu_percent']:.1f}% | {sum(v['dropped']):.0f} |")
print("\nA call that finds something waiting:\n\n| topics | library | WaitSet | Subscriber::wait_for |\n|---:|---|---:|---:|")
for (bench, topics, _, _, impl), v in sorted(rows.items()):
    if bench == "wait_call":
        one = v.get("subscriber_wait_for_ns")
        print(f"| {topics} | {impl} | {statistics.median(v['set_ns']):.1f} ns | "
              f"{f'{statistics.median(one):.1f} ns' if one else ''} |")
