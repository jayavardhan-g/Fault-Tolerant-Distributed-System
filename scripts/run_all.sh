#!/usr/bin/env bash
# Regenerates every file under results/ from scratch.
#
#   ./scripts/run_all.sh correctness   checker self-test, snapshot, partition and
#                                      linearizability runs (arms in parallel)
#   ./scripts/run_all.sh perf          chaos matrix vs the original code, compaction
#                                      bench, resharding (one at a time, nothing
#                                      else running, so fsync is not shared)
#   ./scripts/run_all.sh               both (about 75 minutes)
#
# Node data and scratch files go to data/ (gitignored). Needs only g++ and
# Python 3; the baseline is the original commit 2a19135, built from git.

set -u
cd "$(dirname "$0")/.."
WHAT=${1:-all}
WORK=$PWD/data/tmp
mkdir -p "$WORK" results data
export TMPDIR=$WORK

./build.sh >/dev/null || exit 1
cp raftkv data/raftkv-run
BIN=data/raftkv-run

if [ ! -x data/raftkv-baseline ]; then
  rm -rf data/baseline-src && mkdir -p data/baseline-src
  git archive 2a19135 | tar -x -C data/baseline-src
  (cd data/baseline-src && ./build.sh >/dev/null) && cp data/baseline-src/raftkv data/raftkv-baseline
fi

correctness() {
  python3 scripts/test_linearizability.py > results/checker_selftest.txt 2>&1

  # Snapshot test x10, then one summary file.
  rm -rf "$WORK/snap" && mkdir -p "$WORK/snap"
  for i in $(seq 1 10); do
    python3 scripts/snapshot_test.py --binary $BIN --work-dir "$WORK" --json "$WORK/snap/$i.json" \
      > /dev/null 2>&1
  done
  python3 - "$WORK/snap" > results/snapshot_test.json <<'EOF'
import glob, json, sys
runs = [json.load(open(p)) for p in sorted(glob.glob(sys.argv[1] + "/*.json"))]
print(json.dumps({"runs": len(runs), "passed": sum(r["pass"] for r in runs),
                  "follower_snapshots_installed_min": min(r.get("follower_snapshots_installed", 0) for r in runs),
                  "keys_lost_after_full_restart_max": max(r.get("lost_after_restart", -1) for r in runs),
                  "detail": runs}, indent=2))
EOF

  python3 scripts/partition_test.py --binary $BIN --nodes 3 --reps 5 --work-dir "$WORK" \
    --base-port 7301 --json results/partition_test.json > results/partition_test.log 2>&1
  python3 scripts/partition_test.py --binary $BIN --nodes 5 --reps 5 --work-dir "$WORK" \
    --base-port 7311 --json results/partition_test_5n.json > results/partition_test_5n.log 2>&1
}

linearizability() {
  local L="python3 scripts/linearizability_test.py --binary $BIN --work-dir $WORK"
  $L --nodes 5 --runs 50 --seed 1000 --base-port 7401 --keep-dir results/lin_failures \
     --json results/lin_5n.json > results/lin_5n.log 2>&1 &
  $L --nodes 3 --runs 30 --seed 2000 --base-port 7421 --keep-dir results/lin_failures \
     --json results/lin_3n.json > results/lin_3n.log 2>&1 &
  # Same seeds and timings, with and without the deliberate stale-read bug.
  $L --nodes 5 --runs 20 --seed 3000 --base-port 7441 --node-args="--quorum-window 4000" \
     --keep-dir results/lin_failures --json results/lin_wide_safe.json > results/lin_wide_safe.log 2>&1 &
  $L --nodes 5 --runs 20 --seed 3000 --base-port 7461 \
     --node-args="--quorum-window 4000 --unsafe-local-reads" \
     --json results/lin_wide_unsafe.json > results/lin_wide_unsafe.log 2>&1 &
  $L --nodes 5 --runs 20 --seed 1000 --base-port 7481 --node-args="--unsafe-local-reads" \
     --json results/lin_default_unsafe.json > results/lin_default_unsafe.log 2>&1 &
  wait
}

perf() {
  python3 scripts/chaos_matrix.py --binary data/raftkv-baseline --binary $BIN --runs 10 \
    --work-dir "$WORK" --out results/chaos_matrix.json > results/chaos_matrix.log 2>&1
  python3 scripts/compaction_bench.py --binary $BIN --work-dir "$WORK" \
    --json results/compaction_bench.json > results/compaction_bench.log 2>&1
  python3 scripts/reshard_test.py --binary $BIN --runs 10 --seed 1 --work-dir "$WORK" \
    --json results/reshard.json > results/reshard.log 2>&1
  python3 scripts/reshard_test.py --binary $BIN --runs 10 --seed 101 --chaos --work-dir "$WORK" \
    --json results/reshard_chaos.json > results/reshard_chaos.log 2>&1
  python3 scripts/reshard_test.py --binary $BIN --runs 5 --seed 201 --unsafe-move --work-dir "$WORK" \
    --json results/reshard_unsafe.json > results/reshard_unsafe.log 2>&1
}

case $WHAT in
  correctness) correctness & linearizability; wait ;;
  perf) perf ;;
  all) correctness & linearizability; wait; perf ;;
  *) echo "usage: $0 [correctness|perf|all]"; exit 2 ;;
esac
echo "done: see results/"
