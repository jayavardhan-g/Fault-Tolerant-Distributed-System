#!/usr/bin/env python3
"""Log compaction test.

1. Start 3 nodes that snapshot every --every entries.
2. SIGKILL one follower, then write --writes keys. The leader compacts its log
   past everything the dead follower has.
3. Restart the follower. The leader can no longer send it entries, so it must
   send an InstallSnapshot; check the follower installed one and converged.
4. SIGKILL every node at once and restart them all: each must rebuild its
   state from snapshot + log on disk, and every key must read back.

    python3 scripts/snapshot_test.py
"""

import argparse
import json
import sys
import time

from raftharness import LocalCluster


def log(message):
    print(f"[snapshot] {message}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="./raftkv")
    parser.add_argument("--writes", type=int, default=500)
    parser.add_argument("--every", type=int, default=50, help="--snapshot-every for the nodes")
    parser.add_argument("--base-port", type=int, default=7201)
    parser.add_argument("--work-dir", default=None)
    parser.add_argument("--json", default=None, help="write the result here")
    args = parser.parse_args()

    cluster = LocalCluster(args.binary, 3, args.base_port, args.work_dir,
                           extra_args=["--snapshot-every", str(args.every)])
    failures = []
    result = {"writes": args.writes, "snapshot_every": args.every}
    try:
        cluster.start()
        leader = cluster.wait_for_leader()
        if leader is None:
            log("FAIL: no leader")
            return 1
        victim = next(n for n in cluster.ids if n != leader)
        log(f"leader is node {leader}; SIGKILL follower {victim}")
        cluster.kill(victim)

        log(f"writing {args.writes} keys with node {victim} down")
        for i in range(args.writes):
            cluster.command(f"SET key{i} value{i}")

        st = cluster.status(leader)
        log(f"leader: last index {st['log_size']}, snapshot at {st['snapshot_index']}, "
            f"{st['log_entries']} entries in memory, {st['snapshots_taken']} snapshots taken")
        result["leader_last_index"] = st["log_size"]
        result["leader_snapshot_index"] = st["snapshot_index"]
        result["leader_log_entries"] = st["log_entries"]
        if st["snapshot_index"] == 0:
            failures.append("leader never compacted its log")
        if st["log_entries"] > 2 * args.every:
            failures.append(f"leader still holds {st['log_entries']} entries")

        log(f"restarting node {victim}")
        cluster.start_node(victim)
        converged = cluster.wait_converged(timeout=20)
        if converged is None:
            failures.append("cluster did not converge after the restart")
        else:
            fs = converged[victim]
            result["follower_snapshots_installed"] = fs["snapshots_installed"]
            log(f"node {victim}: installed {fs['snapshots_installed']} snapshot(s), "
                f"applied {fs['last_applied']}, {fs['keys']} keys, digest {fs['state_digest']}")
            if fs["snapshots_installed"] < 1:
                failures.append("restarted follower caught up without an InstallSnapshot")
            if fs["keys"] != args.writes:
                failures.append(f"follower has {fs['keys']} keys, expected {args.writes}")

        log("SIGKILL all three nodes, then restart them from disk")
        for nid in cluster.ids:
            cluster.kill(nid)
        time.sleep(0.3)
        cluster.start()
        if cluster.wait_for_leader() is None:
            failures.append("no leader after full restart")
        else:
            bad = 0
            for i in range(args.writes):
                if cluster.command(f"GET key{i}") != f"value{i}":
                    bad += 1
            result["lost_after_restart"] = bad
            log(f"after full restart: {args.writes - bad}/{args.writes} keys read back")
            if bad:
                failures.append(f"{bad} keys lost across a full restart")
            if cluster.wait_converged(timeout=20) is None:
                failures.append("cluster did not converge after the full restart")
    finally:
        cluster.close()

    result["pass"] = not failures
    result["failures"] = failures
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(result, handle, indent=2)
    if failures:
        log("RESULT: FAIL")
        for problem in failures:
            log(f"  - {problem}")
        return 1
    log("RESULT: PASS - compaction, InstallSnapshot and restart from snapshot all work")
    return 0


if __name__ == "__main__":
    sys.exit(main())
