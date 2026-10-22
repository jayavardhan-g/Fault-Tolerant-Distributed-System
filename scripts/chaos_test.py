#!/usr/bin/env python3
"""Chaos / integration test for the Raft KV store.

Spins up a local cluster (3 nodes by default), measures write throughput,
kills the live leader (plus --kill - 1 followers), checks that a new leader takes
over, and verifies that every acknowledged write survived the failover.

    python3 scripts/chaos_test.py
    python3 scripts/chaos_test.py --nodes 5 --kill 2
"""

import argparse
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time

FIELD = "\x1f"
TELEMETRY_OFFSET = 1000


def log(message):
    print(f"[chaos] {message}", flush=True)


def send_frame(sock, payload):
    data = payload.encode()
    sock.sendall(struct.pack(">I", len(data)) + data)


def read_exact(sock, count):
    buf = b""
    while len(buf) < count:
        chunk = sock.recv(count - len(buf))
        if not chunk:
            raise OSError("connection closed")
        buf += chunk
    return buf


def read_frame(sock):
    (length,) = struct.unpack(">I", read_exact(sock, 4))
    return read_exact(sock, length).decode()


def rpc(host, port, payload, timeout=1.5):
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        send_frame(sock, payload)
        return read_frame(sock).split(FIELD)


_cached_leader = None


def client_command(nodes, command, retries=25):
    """Sends a KV command, following leader redirects and remembering the leader
    between calls so the common case is a single round trip."""
    global _cached_leader
    for attempt in range(retries):
        targets = [(host, port) for _, host, port in nodes]
        if _cached_leader in targets:
            targets.remove(_cached_leader)
            targets.insert(0, _cached_leader)

        redirected = False
        for host, port in targets:
            try:
                parts = rpc(host, port, FIELD.join(["CLIENT", command]))
            except OSError:
                continue
            if not parts or parts[0] != "CLIENTR":
                continue
            status = parts[1] if len(parts) > 1 else ""
            payload = parts[2] if len(parts) > 2 else ""
            if status == "OK":
                _cached_leader = (host, port)
                return payload
            if status == "REDIRECT" and payload:
                leader_host, leader_port = payload.split(":")
                _cached_leader = (leader_host, int(leader_port))
                redirected = True
                break
        if not redirected:
            time.sleep(0.2)
    raise RuntimeError(f"command failed after retries: {command}")


def telemetry(host, port, timeout=0.4):
    try:
        with socket.create_connection((host, port + TELEMETRY_OFFSET), timeout=timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall(b"GET / HTTP/1.0\r\n\r\n")
            raw = b""
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                raw += chunk
        return json.loads(raw.decode().split("\r\n\r\n", 1)[-1])
    except (OSError, ValueError):
        return None


def cluster_status(nodes):
    return {nid: telemetry(host, port) for nid, host, port in nodes}


def wait_for_leader(nodes, timeout=15.0, exclude=()):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for nid, status in cluster_status(nodes).items():
            if nid in exclude or status is None:
                continue
            if status["role"] == "LEADER":
                return nid
        time.sleep(0.2)
    return None


def start_node(binary, node_id, config, data_dir, profile="lan"):
    return subprocess.Popen(
        [binary, "--id", str(node_id), "--config", config, "--data-dir", data_dir, "--no-shell",
         "--profile", profile],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
    )


def stop_all(procs):
    for proc in procs.values():
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
    time.sleep(0.5)
    for proc in procs.values():
        if proc.poll() is None:
            proc.kill()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="./raftkv")
    parser.add_argument("--writes", type=int, default=100)
    parser.add_argument("--profile", default="lan", help="lan, wifi or slow")
    parser.add_argument("--nodes", type=int, default=3, help="cluster size")
    parser.add_argument("--kill", type=int, default=1,
                        help="nodes to SIGKILL: the leader plus kill-1 followers")
    parser.add_argument("--base-port", type=int, default=5001)
    parser.add_argument("--work-dir", default=None,
                        help="parent folder for the node data (default: system temp)")
    parser.add_argument("--json", default=None, help="append a one-line JSON result here")
    args = parser.parse_args()

    NODES = [(i, "127.0.0.1", args.base_port + i - 1) for i in range(1, args.nodes + 1)]
    if not 1 <= args.kill <= (args.nodes - 1) // 2:
        log(f"--kill must be between 1 and {(args.nodes - 1) // 2} for {args.nodes} nodes")
        return 1

    binary = args.binary
    if not os.path.exists(binary) and os.path.exists(binary + ".exe"):
        binary += ".exe"
    if not os.path.exists(binary):
        log(f"binary not found: {args.binary} (build it first)")
        return 1

    work_dir = tempfile.mkdtemp(prefix="raft-chaos-", dir=args.work_dir)
    config = os.path.join(work_dir, "cluster.conf")
    with open(config, "w") as handle:
        for nid, host, port in NODES:
            handle.write(f"{nid} {host} {port}\n")

    procs = {}
    failures = []
    metrics = {"nodes": args.nodes, "kill": args.kill, "writes": args.writes}
    try:
        log(f"starting {len(NODES)} nodes (data dir {work_dir})")
        for nid, _, _ in NODES:
            procs[nid] = start_node(binary, nid, config, work_dir, args.profile)

        leader = wait_for_leader(NODES)
        if leader is None:
            log("FAIL: no leader elected")
            return 1
        log(f"leader elected: node {leader}")

        log(f"phase 1: writing {args.writes} keys")
        start = time.time()
        for i in range(args.writes):
            client_command(NODES, f"SET key{i} value{i}")
        elapsed = time.time() - start
        log(f"throughput: {args.writes / elapsed:.1f} writes/sec ({elapsed:.2f}s total)")
        metrics["writes_per_sec"] = round(args.writes / elapsed, 1)

        log("verifying reads before the crash")
        for i in range(0, args.writes, max(1, args.writes // 10)):
            got = client_command(NODES, f"GET key{i}")
            if got != f"value{i}":
                failures.append(f"pre-crash read key{i} = {got!r}")

        victims = [leader] + [n[0] for n in NODES if n[0] != leader][: args.kill - 1]
        log(f"phase 2: SIGKILL the leader (node {leader})"
            + (f" and followers {victims[1:]}" if len(victims) > 1 else ""))
        killed_at = time.time()
        for nid in victims:
            procs[nid].kill()
            procs[nid].wait()
        survivors = [n for n in NODES if n[0] not in victims]

        new_leader = wait_for_leader(survivors, timeout=15.0)
        if new_leader is None:
            log("FAIL: no new leader after crash")
            failures.append("failover did not produce a leader")
        else:
            metrics["failover_s"] = round(time.time() - killed_at, 3)
            log(f"failover succeeded: node {new_leader} is the new leader "
                f"({metrics['failover_s']:.2f}s after the kill)")

        log("phase 3: verifying zero data loss on the survivors")
        for i in range(args.writes):
            got = client_command(survivors, f"GET key{i}")
            if got != f"value{i}":
                failures.append(f"post-crash read key{i} = {got!r}")
        log("all acknowledged writes still readable" if not failures else "data loss detected")

        log("phase 4: writing to the new leader")
        for i in range(args.writes, args.writes + 20):
            client_command(survivors, f"SET key{i} value{i}")
        if client_command(survivors, f"GET key{args.writes}") != f"value{args.writes}":
            failures.append("write to new leader not visible")

        log(f"phase 5: restarting node(s) {victims} and waiting for catch-up")
        for nid in victims:
            procs[nid] = start_node(binary, nid, config, work_dir, args.profile)
        target_commit = max(
            s["commit_index"] for s in cluster_status(survivors).values() if s
        )
        for nid in victims:
            deadline = time.time() + 15
            caught_up = False
            while time.time() < deadline:
                status = telemetry(NODES[nid - 1][1], NODES[nid - 1][2])
                if status and status["commit_index"] >= target_commit:
                    caught_up = True
                    break
                time.sleep(0.3)
            if caught_up:
                log(f"node {nid} caught up to commit index {target_commit}")
            else:
                failures.append(f"restarted node {nid} never caught up")

        log("phase 6: checking every node converged on the same log")
        time.sleep(1.5)
        statuses = [s for s in cluster_status(NODES).values() if s]
        commits = {s["commit_index"] for s in statuses}
        terms = {s["term"] for s in statuses}
        if len(statuses) != len(NODES):
            failures.append("not all nodes reachable at the end")
        if len(commits) != 1:
            failures.append(f"commit indexes diverged: {sorted(commits)}")
        if len(terms) != 1:
            failures.append(f"terms diverged: {sorted(terms)}")

        print()
        metrics["pass"] = not failures
        metrics["failures"] = failures[:20]
        if failures:
            log(f"RESULT: FAIL ({len(failures)} problems)")
            for problem in failures[:20]:
                log(f"  - {problem}")
            return 1
        log("RESULT: PASS - failover safe, no data loss, cluster converged")
        return 0
    finally:
        stop_all(procs)
        shutil.rmtree(work_dir, ignore_errors=True)
        if args.json:
            metrics.setdefault("pass", False)
            with open(args.json, "a") as handle:
                handle.write(json.dumps(metrics) + "\n")


if __name__ == "__main__":
    sys.exit(main())
