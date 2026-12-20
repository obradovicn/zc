#!/usr/bin/env python3
"""Runs the bench_ipc matrix and prints a markdown table (median of N repetitions).
usage: run_bench_ipc.py ./bench_ipc [--reps 3] [--secs 1.5]
       run_bench_ipc.py ./bench_ipc --pingpong [--reps 3]     (ping-pong, same metric as the iceoryx2 benchmark)"""
import re, statistics, subprocess, sys

exe = sys.argv[1]
reps = int(sys.argv[sys.argv.index("--reps") + 1]) if "--reps" in sys.argv else 3
secs = sys.argv[sys.argv.index("--secs") + 1] if "--secs" in sys.argv else "1.5"
modes = {"direct": []}
periods = [2000, 1000, 500, 0]
sizes = [64, 4096]

def run(mode, size, period):
    cmd = [exe, "--mode", mode, "--size", str(size), "--period-ns", str(period), "--secs", secs] + modes[mode]
    if size > 64:
        cmd.append("--touch")
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=60).stdout
    kv = dict(re.findall(r"(\w+)=(\S+)", out))
    return {k: float(v) for k, v in kv.items() if re.fullmatch(r"[\d.]+", v)} if "p50" in kv else None

if "--pingpong" in sys.argv:
    cases = [(16, False), (64, False), (1024, False), (4096, False), (4096, True)]
    iters = {"direct": 1000000}
    print("| payload | mode | mean half RTT ns (iceoryx2 metric) | p50 ns | p99 ns | p99.9 ns |")
    print("|---:|---|---:|---:|---:|---:|")
    for size, touch in cases:
        for mode in modes:
            rs = []
            for _ in range(reps):
                cmd = [exe, "--pingpong", "--mode", mode, "--size", str(size), "--iters", str(iters[mode])] + modes[mode]
                if touch:
                    cmd.append("--touch")
                out = subprocess.run(cmd, capture_output=True, text=True, timeout=300).stdout
                kv = dict(re.findall(r"(\w+)=(\S+)", out))
                if "p50" in kv:
                    rs.append({k: float(v) for k, v in kv.items() if re.fullmatch(r"[\d.]+", v)})
            label = f"{size} B" + (" + touch" if touch else "")
            if not rs:
                print(f"| {label} | {mode} | fail | | | |")
                continue
            med = lambda k: statistics.median(r[k] for r in rs)
            print(f"| {label} | {mode} | {med('half_rtt_mean_ns'):.0f} | {med('p50'):.0f} | {med('p99'):.0f} | {med('p999'):.0f} |", flush=True)
    sys.exit(0)

print("| size | period | mode | delivered Mmsg/s | dropped % | p50 ns | p99 ns | p99.9 ns |")
print("|---:|---:|---|---:|---:|---:|---:|---:|")
for size in sizes:
    for period in periods:
        for mode in modes:
            rs = [r for r in (run(mode, size, period) for _ in range(reps)) if r]
            if not rs:
                print(f"| {size} | {period or 'max'} | {mode} | fail | | | | |")
                continue
            med = lambda k: statistics.median(r[k] for r in rs)
            print(f"| {size} | {period or 'unpaced'} | {mode} | {med('rate_mmsg'):.3f} | {med('dropped_pct'):.2f} "
                  f"| {med('p50'):.0f} | {med('p99'):.0f} | {med('p999'):.0f} |", flush=True)
