"""Shared helpers for the test scripts: wire format, telemetry, and a local
cluster of raftkv processes that can be started, killed and restarted.

Only the standard library is used, so every test runs on a bare Python 3.
"""

import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import time

FIELD = "\x1f"
TELEMETRY_OFFSET = 1000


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


def rpc(host, port, parts, timeout=1.5):
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        send_frame(sock, FIELD.join(parts))
        return read_frame(sock).split(FIELD)


def telemetry(host, port, timeout=0.5):
    try:
        with socket.create_connection((host, port + TELEMETRY_OFFSET), timeout=timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall(b"GET / HTTP/1.0\r\n\r\n")
            raw = b""
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                raw += chunk
        return json.loads(raw.decode().split("\r\n\r\n", 1)[-1])
    except (OSError, ValueError):
        return None


class LocalCluster:
    """N raftkv processes on 127.0.0.1, ports base_port .. base_port+N-1."""

    def __init__(self, binary, nodes=3, base_port=7201, work_dir=None, extra_args=(),
                 keep_output=False):
        self.binary = binary
        self.ids = list(range(1, nodes + 1))
        self.addr = {i: ("127.0.0.1", base_port + i - 1) for i in self.ids}
        self.extra_args = list(extra_args)
        self.keep_output = keep_output
        self.dir = tempfile.mkdtemp(prefix="raftkv-", dir=work_dir)
        self.config = os.path.join(self.dir, "cluster.conf")
        with open(self.config, "w") as handle:
            for i in self.ids:
                handle.write(f"{i} {self.addr[i][0]} {self.addr[i][1]}\n")
        self.procs = {}

    # --- processes -----------------------------------------------------------

    def start_node(self, nid, extra=()):
        out = subprocess.DEVNULL
        if self.keep_output:
            out = open(os.path.join(self.dir, f"node{nid}.out"), "a")
        self.procs[nid] = subprocess.Popen(
            [self.binary, "--id", str(nid), "--config", self.config, "--data-dir", self.dir,
             "--no-shell", *self.extra_args, *extra],
            stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)

    def start(self):
        for nid in self.ids:
            self.start_node(nid)

    def kill(self, nid):
        """SIGKILL: no shutdown code runs, exactly like a power cut."""
        proc = self.procs.get(nid)
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait()

    def running(self, nid):
        proc = self.procs.get(nid)
        return proc is not None and proc.poll() is None

    def close(self, keep_dir=False):
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
        deadline = time.time() + 2
        for proc in self.procs.values():
            try:
                proc.wait(timeout=max(0.05, deadline - time.time()))
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        if not keep_dir:
            shutil.rmtree(self.dir, ignore_errors=True)

    # --- observation -----------------------------------------------------------

    def status(self, nid):
        return telemetry(*self.addr[nid])

    def statuses(self, ids=None):
        return {nid: self.status(nid) for nid in (ids or self.ids)}

    def leader(self, ids=None):
        """The node that is leader in the highest term, or None."""
        best = None
        for nid, s in self.statuses(ids).items():
            if s and s["role"] == "LEADER" and (best is None or s["term"] > best[1]):
                best = (nid, s["term"])
        return best[0] if best else None

    def wait_for_leader(self, ids=None, timeout=15.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            nid = self.leader(ids)
            if nid is not None:
                return nid
            time.sleep(0.1)
        return None

    def wait_converged(self, ids=None, timeout=20.0):
        """Waits until every listed node has applied the same index and holds
        the same key-value state. Returns the statuses, or None on timeout."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            st = self.statuses(ids)
            if all(st.values()):
                applied = {s["last_applied"] for s in st.values()}
                digests = {s["state_digest"] for s in st.values()}
                commits = {s["commit_index"] for s in st.values()}
                if len(applied) == 1 and len(digests) == 1 and len(commits) == 1:
                    return st
            time.sleep(0.2)
        return None

    # --- faults (nodes must run with --fault-injection) -------------------------

    def fault(self, nid, peer="*", block=False, drop=0.0, delay=(0, 0)):
        try:
            rpc(*self.addr[nid], ["FAULT", "set", str(peer), "1" if block else "0", str(drop),
                                  str(delay[0]), str(delay[1])], timeout=1.0)
            return True
        except OSError:
            return False  # node is down; it starts with no rules when restarted

    def partition(self, *groups):
        """Cuts every link between nodes in different groups. Nodes not listed
        form one more group of their own."""
        listed = {n for g in groups for n in g}
        groups = [set(g) for g in groups] + ([set(self.ids) - listed] if set(self.ids) - listed else [])
        self.heal()
        for g in groups:
            for nid in g:
                for other in self.ids:
                    if other not in g:
                        self.fault(nid, other, block=True)

    def heal(self):
        for nid in self.ids:
            try:
                rpc(*self.addr[nid], ["FAULT", "clear"], timeout=1.0)
            except OSError:
                pass

    # --- requests --------------------------------------------------------------

    def command(self, command, ids=None, wait=15.0):
        """Runs a command to completion, following redirects and retrying through
        elections. For setup and verification only: a retry after a lost reply
        can apply a write twice, so histories under test use try_command."""
        deadline = time.time() + wait
        targets = list(ids or self.ids)
        last = "no reply"
        while time.time() < deadline:
            for nid in targets:
                try:
                    parts = rpc(*self.addr[nid], ["CLIENT", command], timeout=3.0)
                except OSError:
                    continue
                if len(parts) >= 3 and parts[0] == "CLIENTR" and parts[1] == "OK":
                    return parts[2]
                last = " ".join(parts[1:])
            time.sleep(0.1)
        raise RuntimeError(f"{command!r} failed: {last}")


def try_command(host, port, command, timeout=3.0):
    """Exactly one attempt against one node, for recording histories.

    Returns (kind, value):
      ("ok", result)        the command was applied and this is its result
      ("redirect", addr)    not the leader; nothing was done
      ("fail", reason)      the node refused it before it entered the log
      ("info", reason)      it may or may not have been applied
    """
    try:
        sock = socket.create_connection((host, port), timeout=timeout)
    except OSError as error:
        return "fail", f"connect: {error}"
    try:
        sock.settimeout(timeout)
        send_frame(sock, FIELD.join(["CLIENT", command]))
        parts = read_frame(sock).split(FIELD)
    except OSError as error:
        return "info", f"no reply: {error}"
    finally:
        sock.close()
    if not parts or parts[0] == "DEAD":
        return "fail", "node is killed"
    status = parts[1] if len(parts) > 1 else ""
    payload = parts[2] if len(parts) > 2 else ""
    if status == "OK":
        return "ok", payload
    if status == "REDIRECT":
        return "redirect", payload
    if status == "ERR" and is_definite_failure(payload):
        return "fail", payload
    return "info", payload


# Errors the node only returns before appending the command to its log. Every
# other error (timeouts, lost leadership) leaves the outcome unknown.
_DEFINITE = ("no leader elected", "no quorum", "this node is killed", "control characters",
             "this write was replaced", "WRONG_GROUP")


def is_definite_failure(reason):
    return any(reason.startswith(prefix) or prefix in reason for prefix in _DEFINITE)
