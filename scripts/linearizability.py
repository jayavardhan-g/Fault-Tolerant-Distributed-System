#!/usr/bin/env python3
"""Linearizability checker for key-value histories (Porcupine-style).

A history is a list of operations, each with the real time it was invoked and
the real time its response arrived:

    {"key": "k1", "op": "set", "value": "a", "result": "OK",  "call": 1.0, "ret": 1.2}
    {"key": "k1", "op": "get",               "result": "a",   "call": 1.1, "ret": 1.3}
    {"key": "k1", "op": "set", "value": "b", "result": None,  "call": 1.4, "ret": None}

`ret: None` marks an indeterminate operation: the client never learned whether
it took effect (timeout, lost leadership). It may take effect at any moment
after its call, or never. Operations known to have failed are left out.

The history is linearizable if every key's sub-history is (linearizability is
local, Herlihy & Wing 1990), and each key is checked with the Wing & Gong
search, with Lowe's memoisation of (operations linearized, state) pairs - the
algorithm Porcupine implements. Each key is a register that may be absent:

    set v     -> "OK", state becomes v
    get       -> state, or "NIL" if absent
    delete    -> "OK" if present else "NIL", state becomes absent

    python3 scripts/linearizability.py history.json
"""

import json
import math
import sys
from collections import defaultdict

ABSENT = None


def step(state, op):
    """Applies op to the register. Returns (allowed, new_state)."""
    kind = op["op"]
    known = op["ret"] is not None
    if kind == "set":
        return (not known or op["result"] == "OK"), op["value"]
    if kind == "get":
        expected = "NIL" if state is ABSENT else state
        return (not known or op["result"] == expected), state
    if kind == "delete":
        expected = "NIL" if state is ABSENT else "OK"
        return (not known or op["result"] == expected), ABSENT
    raise ValueError(f"unknown op {kind!r}")


class _Entry:
    __slots__ = ("op", "is_call", "match", "prev", "next")

    def __init__(self, op, is_call):
        self.op, self.is_call = op, is_call
        self.match = self.prev = self.next = None


def _build_list(ops):
    events = []
    for i, op in enumerate(ops):
        ret = math.inf if op["ret"] is None else op["ret"]
        # At equal timestamps calls sort first, which treats the two operations
        # as concurrent: the permissive choice.
        events.append((op["call"], 0, i))
        events.append((ret, 1, i))
    events.sort()
    head = _Entry(None, False)
    calls = {}
    tail = head
    for _, kind, i in events:
        entry = _Entry(i, kind == 0)
        if kind == 0:
            calls[i] = entry
        else:
            calls[i].match = entry
        tail.next, entry.prev = entry, tail
        tail = entry
    return head


def _lift(entry):
    entry.prev.next = entry.next
    entry.next.prev = entry.prev  # a call is always followed by something
    match = entry.match
    match.prev.next = match.next
    if match.next is not None:
        match.next.prev = match.prev


def _unlift(entry):
    match = entry.match
    match.prev.next = match
    if match.next is not None:
        match.next.prev = match
    entry.prev.next = entry
    entry.next.prev = entry


def check_register(ops, max_steps=5_000_000):
    """Checks one key's operations. Returns "ok", "violation" or "unknown"
    (the search ran past max_steps)."""
    # An indeterminate read has no effect and no observed output: drop it.
    ops = [op for op in ops if not (op["op"] == "get" and op["ret"] is None)]
    if not ops:
        return "ok"
    head = _build_list(ops)
    cache = set()
    stack = []
    linearized = 0
    state = ABSENT
    entry = head.next
    steps = 0
    while head.next is not None:
        steps += 1
        if steps > max_steps:
            return "unknown"
        if entry.is_call:
            allowed, new_state = step(state, ops[entry.op])
            if allowed:
                key = (linearized | (1 << entry.op), new_state)
                if key not in cache:
                    cache.add(key)
                    stack.append((entry, state))
                    state = new_state
                    linearized = key[0]
                    _lift(entry)
                    entry = head.next
                    continue
            entry = entry.next
        else:
            # The earliest pending response belongs to an operation we could
            # not place before it: undo the last choice and try the next one.
            if not stack:
                return "violation"
            entry, state = stack.pop()
            linearized &= ~(1 << entry.op)
            _unlift(entry)
            entry = entry.next
    return "ok"


def check_history(history, max_steps=5_000_000):
    """Returns {"result": "ok"|"violation"|"unknown", "keys": {key: result},
    "bad_keys": [...]} for a whole key-value history."""
    by_key = defaultdict(list)
    for op in history:
        by_key[op["key"]].append(op)
    results = {key: check_register(ops, max_steps) for key, ops in by_key.items()}
    bad = sorted(k for k, r in results.items() if r == "violation")
    unknown = sorted(k for k, r in results.items() if r == "unknown")
    overall = "violation" if bad else ("unknown" if unknown else "ok")
    return {"result": overall, "keys": results, "bad_keys": bad, "unknown_keys": unknown}


def main():
    if len(sys.argv) != 2:
        print(__doc__)
        return 2
    with open(sys.argv[1]) as handle:
        data = json.load(handle)
    history = data["history"] if isinstance(data, dict) else data
    verdict = check_history(history)
    print(json.dumps({k: v for k, v in verdict.items() if k != "keys"}))
    return 0 if verdict["result"] == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())
