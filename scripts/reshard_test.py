#!/usr/bin/env python3
"""Live resharding test across several Raft groups.

Starts --groups replica groups of 3 nodes each. Group 1 owns every slot at the
start. Clients run a mixed read/write/delete load for --duration seconds;
--move-at seconds in, the coordinator rebalances the slots evenly across all
groups while the load keeps running. With --chaos, a random node of a group
taking part in each move is SIGKILLed during the rebalance and restarted.

Checks: the recorded history is linearizable, every slot ends up owned by
exactly one group with nothing left frozen, and every key reads back.
Reports throughput and latency before, during and after the rebalance.

    python3 scripts/reshard_test.py --json results/reshard.json
"""

import argparse
import json
import random
import statistics
import sys
import threading
import time

from linearizability import check_history
from raftharness import LocalCluster
from shardkv import Coordinator, Group, ShardedClient, balanced_plan


def log(message):
    print(f"[reshard] {message}", flush=True)


def percentile(values, q):
    if not values:
        return None
    values = sorted(values)
    return values[min(len(values) - 1, int(q * len(values)))]


def phase_stats(ops, start, end):
    window = [o for o in ops if start <= o["call"] < end]
    ok = [o for o in window if o["kind"] == "ok"]
    latencies = [(o["ret"] - o["call"]) * 1000 for o in ok]
    seconds = max(end - start, 1e-9)
    return {"seconds": round(seconds, 2), "ops_ok": len(ok),
            "ops_per_sec": round(len(ok) / seconds, 1),
            "p50_ms": round(percentile(latencies, 0.5), 1) if latencies else None,
            "p99_ms": round(percentile(latencies, 0.99), 1) if latencies else None,
            "failed": sum(o["kind"] == "fail" for o in window),
            "indeterminate": sum(o["kind"] == "info" for o in window)}


def client_loop(client, rng, keys, stop, ops, lock, proc):
    seq = 0
    while not stop.is_set():
        key = rng.choice(keys)
        r = rng.random()
        if r < 0.5:
            kind, command, value = "get", f"GET {key}", None
        elif r < 0.9:
            seq += 1
            value = f"p{proc}.{seq}"
            kind, command = "set", f"SET {key} {value}"
        else:
            kind, command, value = "delete", f"DELETE {key}", None
        call = time.monotonic()
        outcome, result, gid = client.attempt(command, key)
        ret = time.monotonic()
        with lock:
            ops.append({"key": key, "op": kind, "value": value, "process": proc, "call": call,
                        "ret": ret, "kind": outcome, "result": result, "group": gid})
        if outcome != "ok":
            time.sleep(0.02)


def chaos_loop(clusters, rng, stop, events):
    """While the rebalance runs: SIGKILL a random node, restart it a second later."""
    while not stop.wait(rng.uniform(0.2, 0.8)):
        gid = rng.choice(list(clusters))
        nid = rng.choice(clusters[gid].ids)
        clusters[gid].kill(nid)
        events.append(f"kill group {gid} node {nid}")
        if stop.wait(1.0):
            clusters[gid].start_node(nid)
            break
        clusters[gid].start_node(nid)


def run(args, seed):
    rng = random.Random(seed)
    clusters = {}
    try:
        for g in range(1, args.groups + 1):
            extra = ["--shards", str(args.shards), "--shard-group", str(g),
                     "--snapshot-every", str(args.snapshot_every)]
            clusters[g] = LocalCluster(args.binary, 3, args.base_port + 10 * (g - 1),
                                       args.work_dir, extra_args=extra)
            clusters[g].start()
        for c in clusters.values():
            if c.wait_for_leader() is None:
                raise RuntimeError("a group elected no leader")

        def groups():
            return [Group(g, [c.addr[n] for n in c.ids]) for g, c in clusters.items()]

        keys = [f"key{i}" for i in range(args.keys)]
        loader = ShardedClient(groups(), args.shards)
        ops, lock, stop = [], threading.Lock(), threading.Event()
        for key in keys:
            call = time.monotonic()
            kind, result, gid = loader.attempt(f"SET {key} init", key)
            ops.append({"key": key, "op": "set", "value": "init", "process": -1, "call": call,
                        "ret": time.monotonic(), "kind": kind, "result": result, "group": gid})

        threads = [threading.Thread(target=client_loop,
                                    args=(ShardedClient(groups(), args.shards),
                                          random.Random(seed * 100 + p), keys, stop, ops, lock, p))
                   for p in range(args.clients)]
        t0 = time.monotonic()
        for t in threads:
            t.start()

        time.sleep(args.move_at)
        coordinator = Coordinator(groups(), unsafe=args.unsafe_move)
        owners, _ = coordinator.owners()
        plan = balanced_plan(owners, list(clusters))
        log(f"seed {seed}: rebalancing {len(plan)} of {args.shards} slots across "
            f"{args.groups} groups under load")
        chaos_stop, chaos_events = threading.Event(), []
        chaos = None
        if args.chaos:
            chaos = threading.Thread(target=chaos_loop,
                                     args=(clusters, random.Random(seed), chaos_stop, chaos_events))
            chaos.start()
        move_start = time.monotonic()
        moves = []
        for i, (slot, src, dst) in enumerate(plan):
            if i > 0:
                time.sleep(args.move_gap)
            cfg, unavailable, total = coordinator.move(slot, src, dst)
            moves.append({"slot": slot, "from": src, "to": dst, "cfg": cfg,
                          "unavailable_ms": round(unavailable * 1000, 1),
                          "total_ms": round(total * 1000, 1)})
        move_end = time.monotonic()
        chaos_stop.set()
        if chaos:
            chaos.join()

        remaining = args.duration - (move_end - t0)
        time.sleep(max(remaining, args.min_after))
        stop.set()
        for t in threads:
            t.join()
        end = time.monotonic()

        # Every slot owned exactly once, nothing frozen, every key readable.
        problems = []
        for c in clusters.values():
            c.wait_converged(timeout=20)
        owners, frozen = Coordinator(groups()).owners()
        if sorted(owners) != list(range(args.shards)):
            problems.append(f"slots without an owner: {sorted(set(range(args.shards)) - set(owners))}")
        if frozen:
            problems.append(f"slots left frozen: {sorted(frozen)}")
        per_group = {g: sum(1 for o in owners.values() if o == g) for g in clusters}
        reader = ShardedClient(groups(), args.shards, wait=15)
        history = [o for o in ops if o["kind"] != "fail"]
        for key in keys:
            call = time.monotonic()
            kind, value, _ = reader.attempt(f"GET {key}", key)
            if kind != "ok":
                problems.append(f"final read of {key} failed: {value}")
                continue
            history.append({"key": key, "op": "get", "value": None, "call": call,
                            "ret": time.monotonic(), "result": value, "kind": "ok"})
        for o in history:
            if o["kind"] == "info":
                o["ret"], o["result"] = None, None
        verdict = check_history(history)
        if verdict["result"] != "ok":
            problems.append(f"linearizability: {verdict['result']} on {verdict['bad_keys']}")

        result = {
            "seed": seed, "pass": not problems, "problems": problems,
            "linearizability": verdict["result"], "slots_per_group": per_group,
            "moves": moves, "chaos_events": chaos_events,
            "before": phase_stats(ops, t0, move_start),
            "during": phase_stats(ops, move_start, move_end),
            "after": phase_stats(ops, move_end, end),
            "slot_unavailable_ms_median": statistics.median(m["unavailable_ms"] for m in moves),
            "slot_unavailable_ms_max": max(m["unavailable_ms"] for m in moves),
        }
        return result
    finally:
        for c in clusters.values():
            c.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="./raftkv")
    parser.add_argument("--groups", type=int, default=3)
    parser.add_argument("--shards", type=int, default=16)
    parser.add_argument("--keys", type=int, default=64)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--duration", type=float, default=25.0)
    parser.add_argument("--move-at", type=float, default=8.0)
    parser.add_argument("--min-after", type=float, default=8.0,
                        help="seconds of load measured after the rebalance at least")
    parser.add_argument("--snapshot-every", type=int, default=200)
    parser.add_argument("--move-gap", type=float, default=0.5,
                        help="pause between slot moves, so the rebalance spans a while")
    parser.add_argument("--chaos", action="store_true")
    parser.add_argument("--unsafe-move", action="store_true",
                        help="test only: buggy migration order the checker must catch")
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--base-port", type=int, default=7601)
    parser.add_argument("--work-dir", default=None)
    parser.add_argument("--json", default=None)
    args = parser.parse_args()

    results = []
    for i in range(args.runs):
        r = run(args, args.seed + i)
        results.append(r)
        b, d, a = r["before"], r["during"], r["after"]
        log(f"seed {r['seed']}: {'PASS' if r['pass'] else 'FAIL'}  slots {r['slots_per_group']}  "
            f"ops/s before {b['ops_per_sec']} during {d['ops_per_sec']} after {a['ops_per_sec']}  "
            f"p99 ms {b['p99_ms']}/{d['p99_ms']}/{a['p99_ms']}  "
            f"slot unavailable median {r['slot_unavailable_ms_median']} ms "
            f"max {r['slot_unavailable_ms_max']} ms  kills {len(r['chaos_events'])}  "
            f"{r['problems']}")

    summary = {"config": {k: v for k, v in vars(args).items() if k != "json"},
               "runs": len(results), "passed": sum(r["pass"] for r in results)}
    for phase in ("before", "during", "after"):
        summary[f"{phase}_ops_per_sec_median"] = statistics.median(
            r[phase]["ops_per_sec"] for r in results)
        summary[f"{phase}_p99_ms_median"] = statistics.median(
            r[phase]["p99_ms"] for r in results if r[phase]["p99_ms"] is not None)
    summary["after_over_before_median"] = round(statistics.median(
        r["after"]["ops_per_sec"] / r["before"]["ops_per_sec"] for r in results), 2)
    summary["slot_unavailable_ms_median"] = statistics.median(
        r["slot_unavailable_ms_median"] for r in results)
    summary["results"] = results
    log(f"{summary['passed']}/{summary['runs']} passed; ops/s before "
        f"{summary['before_ops_per_sec_median']} -> after {summary['after_ops_per_sec_median']} "
        f"(paired ratio {summary['after_over_before_median']}x)")
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(summary, handle, indent=2)
    return 0 if summary["passed"] == summary["runs"] else 1


if __name__ == "__main__":
    sys.exit(main())
