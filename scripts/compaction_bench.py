#!/usr/bin/env python3
"""Write throughput with and without log compaction.

Every persist rewrites the log file, so without compaction each write costs
more as the log grows. One client writes --writes keys back to back to a
3-node cluster; throughput is reported per block of --block writes. Arms are
interleaved (off, on, off, on, ...) and the first pair is discarded as warm-up.

    python3 scripts/compaction_bench.py --json results/compaction_bench.json
"""

import argparse
import json
import statistics
import sys
import time

from raftharness import LocalCluster


def one_run(args, every):
    cluster = LocalCluster(args.binary, 3, args.base_port, args.work_dir,
                           extra_args=["--snapshot-every", str(every)])
    try:
        cluster.start()
        cluster.wait_for_leader()
        cluster.command("SET warm up")
        blocks = []
        start = time.monotonic()
        for i in range(args.writes):
            cluster.command(f"SET key{i} value{i}")
            if (i + 1) % args.block == 0:
                now = time.monotonic()
                blocks.append(round(args.block / (now - start), 1))
                start = now
        return blocks
    finally:
        cluster.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="./raftkv")
    parser.add_argument("--writes", type=int, default=6000)
    parser.add_argument("--block", type=int, default=1000)
    parser.add_argument("--every", type=int, default=1000, help="--snapshot-every of the 'on' arm")
    parser.add_argument("--reps", type=int, default=3, help="measured pairs (plus one warm-up)")
    parser.add_argument("--base-port", type=int, default=7801)
    parser.add_argument("--work-dir", default=None)
    parser.add_argument("--json", default=None)
    args = parser.parse_args()

    arms = {"off": [], "on": []}
    for rep in range(args.reps + 1):
        for name, every in (("off", 0), ("on", args.every)):
            blocks = one_run(args, every)
            print(f"rep {rep} compaction {name}: writes/s per {args.block}-write block {blocks}",
                  flush=True)
            if rep > 0:
                arms[name].append(blocks)

    nblocks = args.writes // args.block
    report = {"config": {k: v for k, v in vars(args).items() if k != "json"},
              "warmup_discarded": 1, "runs": arms}
    for name, runs in arms.items():
        report[f"{name}_median_per_block"] = [statistics.median(r[b] for r in runs)
                                              for b in range(nblocks)]
    # Paired: last block over first block within each run, then on/off per pair.
    report["last_block_on_over_off_median"] = round(statistics.median(
        on[-1] / off[-1] for on, off in zip(arms["on"], arms["off"])), 2)
    print(json.dumps({k: v for k, v in report.items() if k not in ("runs", "config")}))
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(report, handle, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
