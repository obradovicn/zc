#!/usr/bin/env python3
"""The small self-driving car of bench/bench_car.cpp, with zc and with iceoryx2, in five situations.

Runs bench_car (tests/ledger_v2) and iceoryx2_car (analysis/iceoryx2, plain Rust) in turns and prints a table
per situation. Build both first: the commands are in tests/ledger_v2/CMakeLists.txt and at the top of
iceoryx2_car.rs. Run it with nothing else going on. In "busy" and "nice"
every processor is fully used for some seconds. Where Linux puts the processes then makes a big difference
from run to run, so give these more --reps.

  bench/run_car.py --zc build/ledger_v2 --iceoryx2 ~/iceoryx2/target/release/iceoryx2_car
"""
import argparse
import collections
import pathlib
import statistics
import subprocess

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--zc", required=True, type=pathlib.Path, help="the folder with bench_car_v1 and _v2")
ap.add_argument("--iceoryx2", required=True)
ap.add_argument("--reps", type=int, default=3)
ap.add_argument("--seconds", default="3")
ap.add_argument("--cases", default="normal,nice,hang,crash,busy")
args = ap.parse_args()

programs = {"zc_v1": args.zc / "bench_car_v1", "zc_v2": args.zc / "bench_car_v2", "iceoryx2": args.iceoryx2}
work = [(case, impl) for case in args.cases.split(",") for impl in programs if case == "normal" or impl != "zc_v1"]

runs = collections.defaultdict(list)  # (case, impl) -> a {(who, what): value or list} for each run
for rep in range(args.reps):
    for case, impl in work if rep % 2 == 0 else reversed(work):
        out = subprocess.run([programs[impl], case, args.seconds], check=True, capture_output=True, text=True, timeout=60).stdout
        run = {}
        for line in out.splitlines():
            f = dict(word.split("=", 1) for word in line.split())
            if "ns" in f:
                run[f["who"], f["what"]] = [int(ns) for ns in f["ns"].split(",") if ns]
            elif f["what"] == "counts":
                for name in ("lost", "bad", "errors", "samples"):
                    run[f["who"], name] = int(f.get(name, 0))
            else:
                run[f["who"], f["what"]] = float(f.get("percent") or f.get("kb"))
        assert not any(v for (_, what), v in run.items() if what in ("bad", "errors")), f"damaged samples or errors: {case} {impl}"
        runs[case, impl].append(run)


def merged(rs, who, what, q):
    """A quantile over the samples of all runs, in us."""
    v = sorted(ns for r in rs for ns in r[who, what])
    return v[int(q * (len(v) - 1))] / 1000


def spread(values, digits=1, unit=""):
    return f"{statistics.median(values):.{digits}f}{unit} ({min(values):.{digits}f} to {max(values):.{digits}f})"


def late(r):
    """Commands that reached the motor more than a millisecond after the motion they react to."""
    v = r["actuator", "imu_to_motor"]
    return 100 * sum(ns > 1_000_000 for ns in v) / len(v)


def all_cpu(r):
    return sum(v for (_, what), v in r.items() if what == "cpu")


def lost(r, recorder):
    return sum(v for (who, what), v in r.items() if what == "lost" and (who == "recorder") == recorder)


rows = [
    ("camera to motor, p50", None, lambda rs: f"{merged(rs, 'actuator', 'camera_to_motor', .5) / 1000:.2f} ms"),
    ("camera to motor, p95", None, lambda rs: f"{merged(rs, 'actuator', 'camera_to_motor', .95) / 1000:.2f} ms"),
    ("camera to motor, longest of a run", None, lambda rs: spread([max(r['actuator', 'camera_to_motor']) / 1e6 for r in rs], 1, " ms")),
    ("- of it handing over, p50", None, lambda rs: f"{merged(rs, 'actuator', 'camera_handover', .5):.0f} us"),
    ("imu to motor, p50", None, lambda rs: f"{merged(rs, 'actuator', 'imu_to_motor', .5):.0f} us"),
    ("imu to motor, p99", None, lambda rs: f"{merged(rs, 'actuator', 'imu_to_motor', .99):.0f} us"),
    ("- of it handing over, p50", None, lambda rs: f"{merged(rs, 'actuator', 'imu_handover', .5):.0f} us"),
    ("- of it handing over, p99", None, lambda rs: f"{merged(rs, 'actuator', 'imu_handover', .99):.0f} us"),
    ("commands over 1 ms old", None, lambda rs: spread([late(r) for r in rs], 2, "%")),
    ("lost, all but the recorder", None, lambda rs: f"{sum(lost(r, False) for r in rs)}"),
    ("lost, recorder", None, lambda rs: spread([lost(r, True) for r in rs], 0)),
    ("recorder: age of an imu sample, p99", "hang", lambda rs: f"{merged(rs, 'recorder', 'hop_imu', .99) / 1000:.0f} ms"),
    ("recorder complete again after", "crash", lambda rs: spread([r['recorder', 'complete'][0] / 1e6 for r in rs], 0, " ms")),
    ("sending an imu sample, p50", None, lambda rs: f"{merged(rs, 'vehicle', 'send_imu', .5):.1f} us"),
    ("sending an imu sample, longest of a run", None, lambda rs: spread([max(r['vehicle', 'send_imu']) / 1000 for r in rs], 0, " us")),
    ("processors, all 11 processes", "normal", lambda rs: spread([all_cpu(r) for r in rs], 1, "%")),
    ("- of it the recorder", "normal", lambda rs: spread([r["recorder", "cpu"] for r in rs], 1, "%")),
    ("shared memory in use", "normal", lambda rs: spread([r["car", "shared_memory"] / 1024 for r in rs], 0, " MB")),
    ("all processes connected after", "normal", lambda rs: spread([r["car", "setup"][0] / 1e6 for r in rs], 0, " ms")),
]
for case in dict.fromkeys(case for case, _ in runs):
    impls = [impl for impl in programs if runs[case, impl]]
    n = len(runs[case, impls[0]])
    print(f"\n### {case}: {n} runs of {args.seconds} s\n\n| | {' | '.join(impls)} |\n|---|{'---:|' * len(impls)}")
    for name, only, value in rows:
        if only in (None, case):
            print(f"| {name} | {' | '.join(value(runs[case, impl]) for impl in impls)} |")
print("\nValues with a range: the median run (lowest to highest run). The others are over the samples of all runs.")
