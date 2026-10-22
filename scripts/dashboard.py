#!/usr/bin/env python3
"""Live monitor for a Raft cluster.

Polls the telemetry port of every node listed in cluster.conf (raft port + 1000)
and redraws four panels: node table, replication progress as seen by the leader,
the last command applied, and a feed of cluster events (elections, term changes,
nodes going down and coming back).

Standard library only. Run it from any machine that can reach the nodes.

    python3 scripts/dashboard.py [cluster.conf]
"""

import json
import os
import socket
import sys
import time
from collections import deque
from datetime import datetime

POLL_INTERVAL = 0.3
TELEMETRY_OFFSET = 1000
MAX_EVENTS = 8

RESET = "\033[0m"
BOLD = "\033[1m"
DIM = "\033[2m"
GREEN = "\033[32m"
YELLOW = "\033[33m"
RED = "\033[31m"
CYAN = "\033[36m"
MAGENTA = "\033[35m"

ROLE_COLOR = {"LEADER": GREEN, "CANDIDATE": YELLOW, "FOLLOWER": CYAN}


def load_cluster(path):
    nodes = []
    with open(path) as handle:
        for line in handle:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) >= 3:
                nodes.append({"id": int(parts[0]), "host": parts[1], "port": int(parts[2])})
    return sorted(nodes, key=lambda node: node["id"])


def fetch_status(host, port, timeout=0.25):
    """Returns (status_dict_or_None, round_trip_ms_or_None)."""
    start = time.time()
    try:
        with socket.create_connection((host, port), timeout=timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall(b"GET /status HTTP/1.0\r\n\r\n")
            chunks = []
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                chunks.append(chunk)
        raw = b"".join(chunks).decode("utf-8", "replace")
        body = raw.split("\r\n\r\n", 1)[-1]
        return json.loads(body), (time.time() - start) * 1000.0
    except (OSError, ValueError):
        return None, None


def human_uptime(ms):
    seconds = int(ms // 1000)
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"


def detect_events(previous, current, events):
    """Compares two polls and appends human-readable events."""
    stamp = datetime.now().strftime("%H:%M:%S")

    def add(color, text):
        events.append(f"{DIM}{stamp}{RESET}  {color}{text}{RESET}")

    for node_id, now in current.items():
        before = previous.get(node_id)
        if now is None:
            if before is not None:
                add(RED, f"node {node_id} became unreachable")
            continue
        if before is None:
            add(GREEN, f"node {node_id} is online ({now['role']}, term {now['term']})")
            continue
        if now["role"] != before["role"]:
            color = GREEN if now["role"] == "LEADER" else YELLOW
            add(color, f"node {node_id} is now {now['role']} (term {now['term']})")
        if now["term"] != before["term"]:
            add(MAGENTA, f"node {node_id} term {before['term']} -> {now['term']}")
        if now.get("snapshots_installed", 0) > before.get("snapshots_installed", 0):
            add(CYAN, f"node {node_id} installed a snapshot from the leader "
                      f"(up to index {now.get('snapshot_index', '?')})")
        if now["is_alive"] != before["is_alive"]:
            if now["is_alive"]:
                add(GREEN, f"node {node_id} revived")
            else:
                add(RED, f"node {node_id} killed (simulated crash)")


def render(nodes, statuses, rtts, events, tick):
    lines = []
    leader_status = next(
        (s for s in statuses.values() if s and s["role"] == "LEADER" and s["is_alive"]), None
    )
    reachable = [s for s in statuses.values() if s]
    terms = {s["term"] for s in reachable}
    commits = {s["commit_index"] for s in reachable}
    spinner = "|/-\\"[tick % 4]

    lines.append(
        f"{BOLD}RAFT CLUSTER MONITOR{RESET}   {DIM}{datetime.now():%H:%M:%S}  "
        f"{spinner} polling every {int(POLL_INTERVAL * 1000)}ms{RESET}"
    )
    lines.append("")

    header = (f"{'NODE':<5}{'ADDRESS':<22}{'ROLE':<11}{'TERM':>5}{'COMMIT':>8}{'APPLIED':>9}"
              f"{'LOG':>6}{'KEYS':>6}{'RTT':>7}{'UPTIME':>9}  STATE")
    lines.append(BOLD + header + RESET)
    lines.append(DIM + "-" * len(header) + RESET)

    for node in nodes:
        address = f"{node['host']}:{node['port']}"
        status = statuses.get(node["id"])
        if status is None:
            lines.append(
                f"{node['id']:<5}{address:<22}{RED}{'--':<11}{RESET}{'-':>5}{'-':>8}{'-':>9}"
                f"{'-':>6}{'-':>6}{'-':>7}{'-':>9}  {RED}unreachable{RESET}"
            )
            continue

        role = status["role"]
        color = ROLE_COLOR.get(role, "")
        rtt = rtts.get(node["id"])
        rtt_text = f"{rtt:.0f}ms" if rtt is not None else "-"
        state = f"{GREEN}healthy{RESET}" if status["is_alive"] else f"{RED}killed{RESET}"
        lines.append(
            f"{status['node_id']:<5}{address:<22}{color}{role:<11}{RESET}"
            f"{status['term']:>5}{status['commit_index']:>8}{status['last_applied']:>9}"
            f"{status['log_size']:>6}{status['keys']:>6}{rtt_text:>7}"
            f"{human_uptime(status['uptime_ms']):>9}  {state}"
        )

    lines.append("")
    if leader_status is not None:
        head = leader_status["log_size"]
        lines.append(
            f"{BOLD}REPLICATION{RESET}  {DIM}as tracked by leader node "
            f"{leader_status['node_id']}, log head = {head}{RESET}"
        )
        if not leader_status["peers"]:
            lines.append(f"  {DIM}single-node cluster{RESET}")
        for peer in sorted(leader_status["peers"], key=lambda p: p["peer_id"]):
            matched = peer["match_index"]
            lag = max(0, head - matched)
            filled = int(round(10 * matched / head)) if head else 10
            bar = "#" * filled + "." * (10 - filled)
            if lag == 0:
                note = f"{GREEN}in sync{RESET}"
            elif statuses.get(peer["peer_id"]) is None:
                note = f"{RED}{lag} behind (unreachable){RESET}"
            else:
                note = f"{YELLOW}{lag} behind{RESET}"
            lines.append(
                f"  node {peer['peer_id']}  match {matched:>6}/{head:<6} "
                f"next {peer['next_index']:<6} [{bar}]  {note}"
            )
        if leader_status.get("snapshot_index"):
            lines.append(
                f"  {DIM}snapshot at index {leader_status['snapshot_index']}, "
                f"{leader_status.get('log_entries', '?')} entries since; a follower behind the "
                f"snapshot is sent it whole{RESET}"
            )
        last_command = leader_status["last_command"] or "(nothing applied yet)"
        lines.append(f"  {DIM}last applied:{RESET} {last_command}")
    else:
        lines.append(f"{BOLD}REPLICATION{RESET}  {RED}no live leader — cluster cannot accept writes{RESET}")

    lines.append("")
    lines.append(f"{BOLD}EVENTS{RESET}")
    if not events:
        lines.append(f"  {DIM}watching...{RESET}")
    for event in list(events)[-MAX_EVENTS:]:
        lines.append("  " + event)

    # Nodes with different timings will fight each other, so make it obvious.
    timings = {s.get("timing", "?") for s in reachable}
    if len(timings) > 1:
        lines.append(
            f"{RED}timings differ between nodes: {', '.join(sorted(timings))}"
            f" — restart them all with the same --profile{RESET}"
        )
    elif timings:
        lines.append(f"{DIM}timings: {next(iter(timings))}{RESET}")

    lines.append("")
    quorum = len(reachable) >= len(nodes) // 2 + 1
    leader_text = f"{GREEN}node {leader_status['node_id']}{RESET}" if leader_status else f"{RED}none{RESET}"
    lines.append(
        f"leader: {leader_text}   reachable: {len(reachable)}/{len(nodes)}   "
        f"quorum: {GREEN + 'yes' + RESET if quorum else RED + 'no' + RESET}   "
        f"terms agree: {GREEN + 'yes' + RESET if len(terms) <= 1 else YELLOW + 'no' + RESET}   "
        f"logs converged: {GREEN + 'yes' + RESET if len(commits) <= 1 else YELLOW + 'catching up' + RESET}"
    )
    lines.append(f"{DIM}Ctrl-C to exit{RESET}")

    frame = "\033[H" + "\n".join(line + "\033[K" for line in lines) + "\033[J"
    sys.stdout.write(frame)
    sys.stdout.flush()


def main():
    config = sys.argv[1] if len(sys.argv) > 1 else "cluster.conf"
    if not os.path.exists(config):
        print(f"config not found: {config}")
        return 1

    nodes = load_cluster(config)
    if not nodes:
        print("no nodes in config")
        return 1

    events = deque(maxlen=200)
    previous = {}
    tick = 0

    sys.stdout.write("\033[?25l\033[2J")
    try:
        while True:
            statuses, rtts = {}, {}
            for node in nodes:
                status, rtt = fetch_status(node["host"], node["port"] + TELEMETRY_OFFSET)
                statuses[node["id"]] = status
                rtts[node["id"]] = rtt

            detect_events(previous, statuses, events)
            previous = statuses

            render(nodes, statuses, rtts, events, tick)
            tick += 1
            time.sleep(POLL_INTERVAL)
    except KeyboardInterrupt:
        pass
    finally:
        sys.stdout.write("\033[?25h\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
