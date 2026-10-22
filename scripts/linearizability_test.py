#!/usr/bin/env python3
"""Randomised Jepsen-style test: concurrent clients record a history of
reads, writes and deletes while a nemesis partitions the network, makes links
lossy and slow, and SIGKILLs and restarts nodes. Each run's history is then
checked for linearizability with linearizability.py.

    python3 scripts/linearizability_test.py --runs 20 --json results/lin.json
    python3 scripts/linearizability_test.py --runs 5 --node-args=--unsafe-local-reads   # must FAIL

Every run uses its own seed, so a failing run can be replayed with --seed.
Histories of failing runs are kept under --keep-dir.
"""

import argparse
import json
import os
import random
import sys
import threading
import time

from linearizability import check_history
from raftharness import LocalCluster, try_command


def log(message):
    print(f"[lin] {message}", flush=True)


class Recorder:
    def __init__(self):
        self.lock = threading.Lock()
        self.history = []
        self.counts = {"ok": 0, "info": 0, "fail": 0}

    def add(self, entry, outcome):
        with self.lock:
            self.counts[outcome] += 1
            if outcome != "fail":
                self.history.append(entry)


def client_loop(cluster, rng, keys, recorder, stop, proc):
    leader = rng.choice(cluster.ids)
    seq = 0
    while not stop.is_set():
        key = rng.choice(keys)
        r = rng.random()
        if r < 0.5:
            kind, command, value = "get", f"GET {key}", None
        elif r < 0.9:
            seq += 1
            value = f"p{proc}.{seq}"  # unique, so a read pins down which write it saw
            kind, command = "set", f"SET {key} {value}"
        else:
            kind, command, value = "delete", f"DELETE {key}", None

        # Mostly the node we believe leads, sometimes any node, so clients do
        # not all share one view of who the leader is.
        if rng.random() < 0.2:
            leader = rng.choice(cluster.ids)
        call = time.monotonic()
        target = cluster.addr[leader]
        outcome, result = "fail", None
        for _hop in range(3):
            outcome, result = try_command(*target, command, timeout=3.0)
            if outcome != "redirect":
                break
            host, _, port = result.partition(":")
            if not port:
                outcome = "fail"
                break
            target = (host, int(port))
            leader = next((n for n, a in cluster.addr.items() if a == target), leader)
        if outcome == "redirect":
            outcome = "fail"
        ret = time.monotonic()

        entry = {"key": key, "op": kind, "value": value, "process": proc, "call": call,
                 "ret": ret if outcome == "ok" else None,
                 "result": result if outcome == "ok" else None}
        recorder.add(entry, outcome)
        if outcome != "ok":
            leader = rng.choice(cluster.ids)  # whoever we asked is not leading
            time.sleep(rng.uniform(0.02, 0.1))
        else:
            time.sleep(rng.uniform(0, 0.01))


def nemesis_loop(cluster, rng, stop, events, max_down):
    down = set()
    t0 = time.monotonic()

    def note(text):
        events.append(f"{time.monotonic() - t0:6.2f}s {text}")

    while not stop.wait(rng.uniform(0.8, 2.5)):
        action = rng.choice(["partition", "isolate-leader", "kill", "lossy", "heal", "restart"])
        if action == "partition":
            ids = list(cluster.ids)
            rng.shuffle(ids)
            cut = rng.randint(1, len(ids) - 1)
            cluster.partition(ids[:cut])
            note(f"partition {sorted(ids[:cut])} | {sorted(ids[cut:])}")
        elif action == "isolate-leader":
            leader = cluster.leader()
            if leader is not None:
                cluster.partition([leader])
                note(f"isolate leader {leader}")
        elif action == "kill" and len(down) < max_down:
            victim = rng.choice([n for n in cluster.ids if n not in down])
            cluster.kill(victim)
            down.add(victim)
            note(f"SIGKILL node {victim}")
        elif action == "lossy":
            drop, delay = rng.uniform(0.05, 0.3), rng.randint(5, 60)
            for nid in cluster.ids:
                cluster.fault(nid, "*", drop=round(drop, 2), delay=(0, delay))
            note(f"lossy drop={drop:.2f} delay<= {delay}ms")
        elif action == "heal":
            cluster.heal()
            note("heal")
        elif action == "restart" and down:
            nid = down.pop()
            cluster.start_node(nid)
            note(f"restart node {nid}")
    cluster.heal()
    for nid in down:
        cluster.start_node(nid)
    note(f"final heal, restarted {sorted(down)}")


def run_once(args, seed, binary):
    rng = random.Random(seed)
    extra = ["--fault-injection", "--snapshot-every", str(args.snapshot_every)] + args.node_args
    cluster = LocalCluster(binary, args.nodes, args.base_port, args.work_dir, extra_args=extra)
    recorder = Recorder()
    events = []
    keys = [f"k{i}" for i in range(args.keys)]
    try:
        cluster.start()
        if cluster.wait_for_leader() is None:
            return {"seed": seed, "result": "no-leader"}
        stop = threading.Event()
        threads = [threading.Thread(target=client_loop,
                                    args=(cluster, random.Random(seed * 1000 + p), keys, recorder,
                                          stop, p))
                   for p in range(args.clients)]
        threads.append(threading.Thread(target=nemesis_loop,
                                        args=(cluster, random.Random(seed * 7 + 1), stop, events,
                                              args.max_down)))
        for t in threads:
            t.start()
        time.sleep(args.duration)
        stop.set()
        for t in threads:
            t.join()

        # Let the healed cluster settle, then read every key once more.
        converged = cluster.wait_converged(timeout=30) is not None
        cluster.wait_for_leader()
        for key in keys:
            call = time.monotonic()
            value = cluster.command(f"GET {key}")
            recorder.add({"key": key, "op": "get", "value": None, "process": -1, "call": call,
                          "ret": time.monotonic(), "result": value}, "ok")
        snaps = sum((s or {}).get("snapshots_installed", 0) for s in cluster.statuses().values())
    finally:
        cluster.close()

    started = time.monotonic()
    verdict = check_history(recorder.history)
    result = {
        "seed": seed, "result": verdict["result"], "bad_keys": verdict["bad_keys"],
        "unknown_keys": verdict["unknown_keys"], "converged": converged,
        "ops_ok": recorder.counts["ok"], "ops_info": recorder.counts["info"],
        "ops_fail": recorder.counts["fail"], "nemesis_events": len(events),
        "kills": sum("SIGKILL" in e for e in events),
        "partitions": sum("partition" in e or "isolate" in e for e in events),
        "snapshots_installed_at_end": snaps,
        "check_seconds": round(time.monotonic() - started, 2),
    }
    if verdict["result"] != "ok" and args.keep_dir:
        os.makedirs(args.keep_dir, exist_ok=True)
        with open(os.path.join(args.keep_dir, f"seed{seed}.json"), "w") as handle:
            json.dump({"result": result, "events": events, "history": recorder.history}, handle)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="./raftkv")
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--seed", type=int, default=1, help="seed of the first run")
    parser.add_argument("--nodes", type=int, default=5)
    parser.add_argument("--clients", type=int, default=6)
    parser.add_argument("--keys", type=int, default=8)
    parser.add_argument("--duration", type=float, default=20.0, help="seconds of chaos per run")
    parser.add_argument("--max-down", type=int, default=None,
                        help="most nodes SIGKILLed at once (default: a minority)")
    parser.add_argument("--snapshot-every", type=int, default=40)
    parser.add_argument("--node-args", default="", help="extra flags for every node")
    parser.add_argument("--base-port", type=int, default=7401)
    parser.add_argument("--work-dir", default=None)
    parser.add_argument("--keep-dir", default=None, help="save histories of failing runs here")
    parser.add_argument("--json", default=None)
    args = parser.parse_args()
    args.node_args = args.node_args.split()
    if args.max_down is None:
        args.max_down = (args.nodes - 1) // 2

    runs = []
    for i in range(args.runs):
        seed = args.seed + i
        r = run_once(args, seed, args.binary)
        runs.append(r)
        log(f"run {i + 1}/{args.runs} seed {seed}: {r['result'].upper()}  "
            f"ok={r.get('ops_ok')} info={r.get('ops_info')} fail={r.get('ops_fail')} "
            f"kills={r.get('kills')} partitions={r.get('partitions')} "
            f"snapshots={r.get('snapshots_installed_at_end')} "
            f"bad={r.get('bad_keys')} check={r.get('check_seconds')}s")

    passed = sum(r["result"] == "ok" for r in runs)
    summary = {
        "runs": len(runs), "passed": passed,
        "violations": sum(r["result"] == "violation" for r in runs),
        "unknown": sum(r["result"] == "unknown" for r in runs),
        "config": {k: v for k, v in vars(args).items() if k not in ("json",)},
        "ops_ok_total": sum(r.get("ops_ok", 0) for r in runs),
        "ops_info_total": sum(r.get("ops_info", 0) for r in runs),
        "kills_total": sum(r.get("kills", 0) for r in runs),
        "partitions_total": sum(r.get("partitions", 0) for r in runs),
        "runs_detail": runs,
    }
    log(f"{passed}/{len(runs)} runs linearizable "
        f"({summary['ops_ok_total']} acknowledged ops, {summary['ops_info_total']} indeterminate, "
        f"{summary['kills_total']} kills, {summary['partitions_total']} partitions)")
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(summary, handle, indent=2)
    return 0 if passed == len(runs) else 1


if __name__ == "__main__":
    sys.exit(main())
