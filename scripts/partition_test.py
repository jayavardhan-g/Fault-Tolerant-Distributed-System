#!/usr/bin/env python3
"""Network-fault scenarios, driven through the in-process fault injector.

  isolate-leader  cut the leader off from everyone: the majority elects a new
                  leader and keeps taking writes, the old one steps down and
                  refuses them, and after healing it catches up.
  lossy           20% message loss and 5-30 ms delay on every link: writes
                  still commit and every replica converges.
  prevote         isolate one follower for --isolate seconds, then heal. Run
                  with and without pre-vote (interleaved, --reps each): counts
                  how far the isolated node's term climbs and whether its
                  return deposes the healthy leader.

    python3 scripts/partition_test.py --json results/partition_test.json
"""

import argparse
import json
import statistics
import sys
import time

from raftharness import LocalCluster, try_command


def log(message):
    print(f"[partition] {message}", flush=True)


def isolate_leader(args):
    failures = []
    cluster = LocalCluster(args.binary, args.nodes, args.base_port, args.work_dir,
                           extra_args=["--fault-injection"])
    try:
        cluster.start()
        old = cluster.wait_for_leader()
        cluster.command("SET before partition")
        rest = [n for n in cluster.ids if n != old]
        log(f"isolate-leader: cutting off leader {old}")
        cluster.partition([old])
        cut_at = time.time()

        new = cluster.wait_for_leader(ids=rest)
        if new is None:
            failures.append("majority did not elect a new leader")
        else:
            log(f"  majority elected node {new} after {time.time() - cut_at:.2f}s")
            for i in range(20):
                cluster.command(f"SET during{i} majority", ids=rest)

        time.sleep(2.0)  # longer than the quorum window
        st = cluster.status(old)
        if st and st["role"] == "LEADER":
            failures.append("isolated old leader still claims leadership")
        kind, value = try_command(*cluster.addr[old], "SET stale write")
        log(f"  write sent to the isolated old leader -> {kind}: {value}")
        if kind == "ok":
            failures.append("isolated old leader accepted a write")

        cluster.heal()
        if cluster.wait_converged(timeout=15) is None:
            failures.append("did not converge after healing")
        elif cluster.command("GET during19") != "majority":
            failures.append("write made during the partition is missing")
    finally:
        cluster.close()
    return {"pass": not failures, "failures": failures}


def lossy(args):
    failures = []
    cluster = LocalCluster(args.binary, args.nodes, args.base_port, args.work_dir,
                           extra_args=["--fault-injection"])
    result = {}
    try:
        cluster.start()
        cluster.wait_for_leader()
        for nid in cluster.ids:
            cluster.fault(nid, "*", drop=0.2, delay=(5, 30))
        log("lossy: 20% loss, 5-30 ms delay on every link; writing 100 keys")
        start = time.time()
        for i in range(100):
            cluster.command(f"SET lossy{i} v{i}", wait=30)
        result["writes_per_sec"] = round(100 / (time.time() - start), 1)
        log(f"  {result['writes_per_sec']} writes/s under loss")
        cluster.heal()
        if cluster.wait_converged(timeout=15) is None:
            failures.append("did not converge after healing")
        bad = sum(cluster.command(f"GET lossy{i}") != f"v{i}" for i in range(100))
        if bad:
            failures.append(f"{bad} keys wrong after loss")
    finally:
        cluster.close()
    result.update({"pass": not failures, "failures": failures})
    return result


def prevote_once(args, prevote):
    extra = ["--fault-injection"] + ([] if prevote else ["--no-prevote"])
    cluster = LocalCluster(args.binary, args.nodes, args.base_port, args.work_dir, extra_args=extra)
    try:
        cluster.start()
        leader = cluster.wait_for_leader()
        time.sleep(1.0)
        before = cluster.status(leader)
        victim = next(n for n in cluster.ids if n != leader)
        cluster.partition([victim])
        time.sleep(args.isolate)
        isolated = cluster.status(victim)
        cluster.heal()
        time.sleep(3.0)
        new_leader = cluster.wait_for_leader()
        after = cluster.status(new_leader)
        converged = cluster.wait_converged(timeout=15) is not None
        return {
            "prevote": prevote,
            "isolated_term_rise": isolated["term"] - before["term"],
            "cluster_term_rise": after["term"] - before["term"],
            "leader_deposed": new_leader != leader or after["term"] != before["term"],
            "converged": converged,
        }
    finally:
        cluster.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="./raftkv")
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--reps", type=int, default=5, help="pre-vote runs per arm")
    parser.add_argument("--isolate", type=float, default=6.0, help="seconds a follower is cut off")
    parser.add_argument("--base-port", type=int, default=7301)
    parser.add_argument("--work-dir", default=None)
    parser.add_argument("--json", default=None)
    args = parser.parse_args()

    report = {"nodes": args.nodes, "isolate_s": args.isolate}
    report["isolate_leader"] = isolate_leader(args)
    report["lossy"] = lossy(args)

    runs = []
    for rep in range(args.reps):
        for prevote in (True, False):
            r = prevote_once(args, prevote)
            log(f"prevote={'on ' if prevote else 'off'} rep {rep}: isolated term +"
                f"{r['isolated_term_rise']}, cluster term +{r['cluster_term_rise']}, "
                f"leader deposed: {r['leader_deposed']}")
            runs.append(r)
    for prevote in (True, False):
        arm = [r for r in runs if r["prevote"] == prevote]
        report["prevote_on" if prevote else "prevote_off"] = {
            "runs": len(arm),
            "isolated_term_rise_median": statistics.median(r["isolated_term_rise"] for r in arm),
            "isolated_term_rise_range": [min(r["isolated_term_rise"] for r in arm),
                                         max(r["isolated_term_rise"] for r in arm)],
            "leader_deposed": sum(r["leader_deposed"] for r in arm),
            "converged": sum(r["converged"] for r in arm),
        }
    report["prevote_runs"] = runs

    on, off = report["prevote_on"], report["prevote_off"]
    failures = report["isolate_leader"]["failures"] + report["lossy"]["failures"]
    if on["leader_deposed"] > 0 or on["isolated_term_rise_median"] > 0:
        failures.append("with pre-vote, the isolated node still disrupted the cluster")
    if on["converged"] < on["runs"] or off["converged"] < off["runs"]:
        failures.append("a pre-vote run did not converge")
    report["pass"] = not failures
    report["failures"] = failures

    log(f"pre-vote on : isolated term +{on['isolated_term_rise_median']} (median), "
        f"leader deposed {on['leader_deposed']}/{on['runs']}")
    log(f"pre-vote off: isolated term +{off['isolated_term_rise_median']} (median), "
        f"leader deposed {off['leader_deposed']}/{off['runs']}")
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(report, handle, indent=2)
    log("RESULT: " + ("PASS" if not failures else "FAIL " + "; ".join(failures)))
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
