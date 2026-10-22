#!/usr/bin/env python3
"""Runs chaos_test.py many times per cluster size and summarises the results.

Binaries are interleaved run by run (A, B, A, B, ...) so that load from other
users on the machine hits every arm equally, and the first run of each arm is
discarded as warm-up.

    python3 scripts/chaos_matrix.py --runs 10 --out results/chaos.json
    python3 scripts/chaos_matrix.py --binary ./raftkv --binary data/raftkv-baseline
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))


def summarise(values):
    if not values:
        return None
    values = sorted(values)
    return {"median": round(statistics.median(values), 3), "min": values[0], "max": values[-1],
            "n": len(values)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", action="append", default=None)
    parser.add_argument("--sizes", default="3,5", help="comma-separated cluster sizes")
    parser.add_argument("--runs", type=int, default=10, help="measured runs per arm (plus 1 warm-up)")
    parser.add_argument("--writes", type=int, default=100)
    parser.add_argument("--base-port", type=int, default=7101)
    parser.add_argument("--out", default=None, help="write the summary JSON here")
    parser.add_argument("--work-dir", default=None)
    args = parser.parse_args()

    binaries = args.binary or ["./raftkv"]
    sizes = [int(s) for s in args.sizes.split(",")]
    rows = {(b, n): [] for b in binaries for n in sizes}

    with tempfile.TemporaryDirectory(dir=args.work_dir) as scratch:
        raw = os.path.join(scratch, "raw.jsonl")
        for rep in range(args.runs + 1):
            for n in sizes:
                for binary in binaries:
                    open(raw, "w").close()
                    cmd = [sys.executable, os.path.join(HERE, "chaos_test.py"), "--binary", binary,
                           "--nodes", str(n), "--kill", str((n - 1) // 2), "--writes",
                           str(args.writes), "--base-port", str(args.base_port), "--json", raw]
                    if args.work_dir:
                        cmd += ["--work-dir", args.work_dir]
                    subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                   timeout=600)
                    with open(raw) as handle:
                        line = handle.read().strip()
                    result = json.loads(line) if line else {"pass": False, "failures": ["no result"]}
                    result["warmup"] = rep == 0
                    rows[(binary, n)].append(result)
                    print(f"rep {rep} n={n} {binary}: pass={result['pass']} "
                          f"wps={result.get('writes_per_sec')} failover={result.get('failover_s')}",
                          flush=True)

    summary = []
    for (binary, n), results in rows.items():
        measured = [r for r in results if not r["warmup"]]
        summary.append({
            "binary": binary, "nodes": n, "kill": (n - 1) // 2,
            "passed": sum(r["pass"] for r in results), "runs": len(results),
            "writes_per_sec": summarise([r["writes_per_sec"] for r in measured if "writes_per_sec" in r]),
            "failover_s": summarise([r["failover_s"] for r in measured if "failover_s" in r]),
            "failures": [r["failures"] for r in results if not r["pass"]],
        })
    for row in summary:
        print(json.dumps(row))
    if args.out:
        with open(args.out, "w") as handle:
            json.dump({"runs_per_arm": args.runs, "warmup_discarded": 1, "writes": args.writes,
                       "rows": summary}, handle, indent=2)
    return 0 if all(r["passed"] == r["runs"] for r in summary) else 1


if __name__ == "__main__":
    sys.exit(main())
