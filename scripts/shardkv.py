#!/usr/bin/env python3
"""Sharding across several raftkv replica groups.

Each group is an ordinary Raft cluster whose nodes run with
`--shards N --shard-group G`. Keys hash to N slots; which group serves which
slot is part of each group's replicated state (see state_machine.h), so there
is no separate configuration service: a client that reaches the wrong group
gets WRONG_GROUP and tries the next one.

A slot moves from group A to group B in three steps, each a command committed
through that group's Raft log and each idempotent for one migration number:

    A: SHARD_FREEZE  slot cfg        -> A stops serving the slot, returns its data
    B: SHARD_INSTALL slot cfg data   -> B starts serving it
    A: SHARD_DROP    slot cfg        -> A deletes its frozen copy

Command line (groups given as comma-separated ip:port lists, in group order):

    python3 scripts/shardkv.py --group 127.0.0.1:5001,... --group ... info
    python3 scripts/shardkv.py --group ... --group ... move <slot> <to-group> <cfg>
    python3 scripts/shardkv.py --group ... --group ... set <key> <value> | get <key>
"""

import argparse
import random
import sys
import time

from raftharness import try_command


def fnv1a32(text):
    h = 2166136261
    for byte in text.encode():
        h ^= byte
        h = (h * 16777619) & 0xFFFFFFFF
    return h


def slot_of(key, shards):
    return fnv1a32(key) % shards


class Group:
    """One replica group: a list of node addresses and a remembered leader."""

    def __init__(self, gid, addrs):
        self.gid = gid
        self.addrs = list(addrs)
        self.leader = None

    def attempt(self, command, timeout=3.0):
        """One request, following up to three leader redirects. Returns the
        (kind, value) of try_command."""
        target = self.leader or random.choice(self.addrs)
        kind, value = "fail", "no attempt"
        for _ in range(3):
            kind, value = try_command(*target, command, timeout=timeout)
            if kind != "redirect":
                break
            host, _, port = value.partition(":")
            if not port:
                return "fail", "no leader"
            target = (host, int(port))
        if kind == "redirect":
            return "fail", "redirect loop"
        self.leader = target if kind == "ok" else None
        return kind, value

    def run(self, command, wait=30.0):
        """Retries until the command is applied. For idempotent commands only."""
        deadline = time.time() + wait
        last = None
        while time.time() < deadline:
            kind, value = self.attempt(command)
            if kind == "ok":
                return value
            last = value
            time.sleep(0.05)
        raise RuntimeError(f"group {self.gid}: {command.split()[0]} failed: {last}")


class ShardedClient:
    def __init__(self, groups, shards, wait=5.0):
        self.groups = groups
        self.shards = shards
        self.wait = wait
        self.owner = {}  # slot -> index into groups, learned from successes

    def attempt(self, command, key):
        """One logical operation, possibly several requests. Returns
        (kind, value, gid). Every request before the last one was a definite
        no-op (redirect, refusal or WRONG_GROUP), so the operation as a whole is
        "ok", "info" (unknown outcome) or "fail" (no effect)."""
        slot = slot_of(key, self.shards)
        index = self.owner.get(slot, 0)
        deadline = time.time() + self.wait
        tried = 0
        while time.time() < deadline:
            group = self.groups[index]
            kind, value = group.attempt(command)
            if kind == "ok":
                self.owner[slot] = index
                return kind, value, group.gid
            if kind == "info":
                return kind, value, group.gid
            if "WRONG_GROUP" in value:
                index = (index + 1) % len(self.groups)
                tried += 1
                if tried % len(self.groups) == 0:
                    time.sleep(0.02)  # every group refused: a move is in flight
            else:
                time.sleep(0.05)  # no leader there right now
        return "fail", "gave up", None


class Coordinator:
    """Moves slots between groups. Migration numbers must only grow; this keeps
    a counter in memory, so a restarted coordinator should pass a higher start."""

    def __init__(self, groups, first_cfg=1, unsafe=False):
        self.groups = {g.gid: g for g in groups}
        self.cfg = first_cfg
        # TEST ONLY: start the destination before stopping the source, the
        # classic resharding bug. Both groups serve the slot for a moment and
        # the destination starts without the data; the checker must notice.
        self.unsafe = unsafe

    def owners(self):
        """{slot: gid} from every group's own replicated view, plus frozen slots."""
        owned, frozen = {}, set()
        for gid, group in self.groups.items():
            info = group.run("SHARD_INFO")
            for item in info.split()[1].split(",") if len(info.split()) > 1 else []:
                slot = int(item.rstrip("*"))
                if item.endswith("*"):
                    frozen.add(slot)
                if slot in owned:
                    raise RuntimeError(f"slot {slot} owned by groups {owned[slot]} and {gid}")
                owned[slot] = gid
        return owned, frozen

    def move(self, slot, src, dst):
        """Returns (cfg, seconds the slot was unavailable, total seconds)."""
        cfg = self.cfg
        self.cfg += 1
        start = time.monotonic()
        if self.unsafe:
            self.groups[dst].run(f"SHARD_INSTALL {slot} {cfg} 00000000")  # empty slot
            time.sleep(0.3)
            self.groups[src].run(f"SHARD_FREEZE {slot} {cfg}")
            self.groups[src].run(f"SHARD_DROP {slot} {cfg}")
            return cfg, 0.0, time.monotonic() - start
        frozen = self.groups[src].run(f"SHARD_FREEZE {slot} {cfg}")
        if not frozen.startswith("OK "):
            raise RuntimeError(f"freeze of slot {slot} on group {src}: {frozen}")
        frozen_at = time.monotonic()
        installed = self.groups[dst].run(f"SHARD_INSTALL {slot} {cfg} {frozen.split()[1]}")
        if installed != "OK":
            raise RuntimeError(f"install of slot {slot} on group {dst}: {installed}")
        available_at = time.monotonic()
        dropped = self.groups[src].run(f"SHARD_DROP {slot} {cfg}")
        if dropped != "OK":
            raise RuntimeError(f"drop of slot {slot} on group {src}: {dropped}")
        return cfg, available_at - frozen_at, time.monotonic() - start


def balanced_plan(owners, gids):
    """Moves that leave every group with an equal share (+-1) of the slots."""
    by_group = {g: sorted(s for s, o in owners.items() if o == g) for g in gids}
    target = {g: len(owners) // len(gids) + (1 if i < len(owners) % len(gids) else 0)
              for i, g in enumerate(gids)}
    moves = []
    for g in gids:
        while len(by_group[g]) > target[g]:
            dst = min(gids, key=lambda x: len(by_group[x]) - target[x])
            slot = by_group[g].pop()
            by_group[dst].append(slot)
            moves.append((slot, g, dst))
    return moves


def parse_group(text):
    addrs = []
    for item in text.split(","):
        host, _, port = item.strip().partition(":")
        addrs.append((host, int(port)))
    return addrs


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", action="append", required=True, help="ip:port,... (repeat)")
    parser.add_argument("--shards", type=int, default=16)
    parser.add_argument("command", nargs="+")
    args = parser.parse_args()
    groups = [Group(i + 1, parse_group(g)) for i, g in enumerate(args.group)]
    verb = args.command[0]
    if verb == "info":
        owners, frozen = Coordinator(groups).owners()
        for g in groups:
            slots = sorted(s for s, o in owners.items() if o == g.gid)
            print(f"group {g.gid}: {len(slots)} slots {slots}")
        if frozen:
            print(f"frozen (mid-move): {sorted(frozen)}")
    elif verb == "move" and len(args.command) == 4:
        slot, dst, cfg = (int(x) for x in args.command[1:])
        owners, _ = Coordinator(groups).owners()
        result = Coordinator(groups, cfg).move(slot, owners[slot], dst)
        print(f"moved slot {slot} from group {owners[slot]} to {dst}: "
              f"unavailable {result[1] * 1000:.0f} ms")
    elif verb in ("set", "get", "delete"):
        client = ShardedClient(groups, args.shards)
        key = args.command[1]
        command = f"{verb.upper()} {key}" + (f" {' '.join(args.command[2:])}" if verb == "set" else "")
        kind, value, gid = client.attempt(command, key)
        print(f"{value}  (group {gid}, {kind})")
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
