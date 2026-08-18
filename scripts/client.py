#!/usr/bin/env python3
"""Standalone client for a raftkv cluster.

Run this on any machine that can reach the nodes — it does not need the C++
build, only Python 3 and a copy of cluster.conf.

    python3 scripts/client.py                      interactive shell
    python3 scripts/client.py set name ajay        one command and exit
    python3 scripts/client.py get name
    python3 scripts/client.py --nodes 192.168.1.103:5001,192.168.1.101:5001

It finds the leader by itself: any node that is not the leader replies with a
redirect, which the client follows and then remembers.
"""

import argparse
import json
import os
import socket
import struct
import sys
import time

FIELD = "\x1f"
DEFAULT_TIMEOUT = 5.0   # per network round trip
DEFAULT_WAIT = 5.0      # total time to keep retrying before giving up


class RaftError(Exception):
    pass


def load_cluster(path):
    nodes = []
    with open(path) as handle:
        for line in handle:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) >= 3:
                nodes.append((parts[1], int(parts[2])))
    return nodes


def parse_nodes(text):
    nodes = []
    for item in text.split(","):
        item = item.strip()
        if not item:
            continue
        host, _, port = item.partition(":")
        nodes.append((host, int(port or 5001)))
    return nodes


class RaftClient:
    """Talks to the cluster, keeping one open connection to the current leader."""

    def __init__(self, nodes, timeout=DEFAULT_TIMEOUT, wait=DEFAULT_WAIT):
        self.nodes = list(nodes)
        self.timeout = timeout
        self.wait = wait
        self.leader = None
        self._sock = None
        self._sock_addr = None

    # --- wire format: 4-byte big-endian length, then the payload -------------

    def _connect(self, addr):
        if self._sock is not None and self._sock_addr == addr:
            return self._sock
        self._drop()
        sock = socket.create_connection(addr, timeout=self.timeout)
        sock.settimeout(self.timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._sock, self._sock_addr = sock, addr
        return sock

    def _drop(self):
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        self._sock, self._sock_addr = None, None

    def _read_exact(self, sock, count):
        buf = b""
        while len(buf) < count:
            chunk = sock.recv(count - len(buf))
            if not chunk:
                raise OSError("connection closed by node")
            buf += chunk
        return buf

    def _call(self, addr, parts):
        """One request/response against one node. Retries once on a dead socket."""
        for attempt in range(2):
            try:
                sock = self._connect(addr)
                data = FIELD.join(parts).encode()
                sock.sendall(struct.pack(">I", len(data)) + data)
                (length,) = struct.unpack(">I", self._read_exact(sock, 4))
                return self._read_exact(sock, length).decode().split(FIELD)
            except OSError:
                self._drop()
                if attempt == 1:
                    raise
        raise OSError("unreachable")

    # --- public API ---------------------------------------------------------

    def command(self, command, wait=None):
        """Runs a KV command, following redirects and waiting out elections.

        Gives up after `wait` seconds so a cluster without a majority reports an
        error instead of hanging."""
        deadline = time.time() + (self.wait if wait is None else wait)
        last_error = "no node reachable"
        while True:
            targets = list(self.nodes)
            if self.leader in targets:
                targets.remove(self.leader)
            if self.leader:
                targets.insert(0, self.leader)

            redirected = False
            for addr in targets:
                try:
                    parts = self._call(addr, ["CLIENT", command])
                except OSError:
                    continue

                if not parts or parts[0] == "DEAD":
                    continue
                if parts[0] != "CLIENTR":
                    continue

                status = parts[1] if len(parts) > 1 else ""
                payload = parts[2] if len(parts) > 2 else ""
                if status == "OK":
                    self.leader = addr
                    return payload
                if status == "REDIRECT" and payload:
                    host, _, port = payload.partition(":")
                    self.leader = (host, int(port))
                    if self.leader not in self.nodes:
                        self.nodes.append(self.leader)
                    redirected = True
                    break
                if status == "ERR":
                    last_error = payload
                    break

            if time.time() >= deadline:
                raise RaftError(last_error)
            if not redirected:
                time.sleep(0.25)

    def cluster_status(self):
        rows = []
        for addr in self.nodes:
            try:
                parts = self._call(addr, ["STATUS"])
                if parts and parts[0] == "STATUSR":
                    rows.append((addr, json.loads(parts[1])))
                else:
                    rows.append((addr, None))
            except (OSError, ValueError):
                rows.append((addr, None))
            finally:
                self._drop()
        return rows

    def close(self):
        self._drop()


def print_status(client):
    print(f"{'NODE':<22}{'ROLE':<11}{'TERM':>5}{'COMMIT':>8}{'LOG':>6}{'KEYS':>6}  STATE")
    for (host, port), status in client.cluster_status():
        address = f"{host}:{port}"
        if status is None:
            print(f"{address:<22}{'--':<11}{'-':>5}{'-':>8}{'-':>6}{'-':>6}  unreachable")
            continue
        state = "healthy" if status["is_alive"] else "killed"
        print(
            f"{address:<22}{status['role']:<11}{status['term']:>5}"
            f"{status['commit_index']:>8}{status['log_size']:>6}{status['keys']:>6}  {state}"
        )
    if client.leader:
        print(f"talking to {client.leader[0]}:{client.leader[1]}")


def benchmark(client, count):
    start = time.time()
    failures = 0
    for i in range(count):
        try:
            client.command(f"SET bench{i} value{i}")
        except RaftError:
            failures += 1
    elapsed = time.time() - start
    print(f"{count} writes in {elapsed:.2f}s -> {count / elapsed:.0f} writes/sec, {failures} failed")


def run_command(client, words):
    """Executes one shell command. Returns False to quit."""
    verb = words[0].lower()

    if verb in ("exit", "quit"):
        return False

    if verb == "help":
        print(
            "  set <key> <value>   write a value through the cluster\n"
            "  get <key>           read a value\n"
            "  delete <key>        remove a key\n"
            "  status              show every node's role, term and log\n"
            "  bench [n]           measure write throughput (default 100)\n"
            "  help / exit"
        )
    elif verb == "status":
        print_status(client)
    elif verb == "bench":
        benchmark(client, int(words[1]) if len(words) > 1 else 100)
    elif verb == "set":
        if len(words) < 3:
            print("usage: set <key> <value>")
        else:
            print(client.command(f"SET {words[1]} {' '.join(words[2:])}"))
    elif verb in ("get", "delete"):
        if len(words) < 2:
            print(f"usage: {verb} <key>")
        else:
            print(client.command(f"{verb.upper()} {words[1]}"))
    else:
        print("unknown command; type help")
    return True


def main():
    parser = argparse.ArgumentParser(add_help=True)
    parser.add_argument("--config", default="cluster.conf", help="cluster file to read nodes from")
    parser.add_argument("--nodes", help="comma separated ip:port list, instead of --config")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT,
                        help="network timeout per request, seconds")
    parser.add_argument("--wait", type=float, default=DEFAULT_WAIT,
                        help="how long to keep retrying during an election before failing")
    parser.add_argument("command", nargs="*", help="run one command and exit")
    args = parser.parse_args()

    if args.nodes:
        nodes = parse_nodes(args.nodes)
    elif os.path.exists(args.config):
        nodes = load_cluster(args.config)
    else:
        print(f"no --nodes given and {args.config} not found")
        return 1

    if not nodes:
        print("no nodes to talk to")
        return 1

    client = RaftClient(nodes, timeout=args.timeout, wait=args.wait)
    try:
        if args.command:
            try:
                run_command(client, args.command)
            except RaftError as error:
                print(f"error: {error}")
                return 1
            return 0

        print("raftkv client — nodes: " + ", ".join(f"{h}:{p}" for h, p in nodes))
        print("type help for commands")
        while True:
            try:
                line = input("client> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not line:
                continue
            try:
                if not run_command(client, line.split()):
                    break
            except RaftError as error:
                print(f"error: {error}")
            except ValueError:
                print("bad argument")
    finally:
        client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
