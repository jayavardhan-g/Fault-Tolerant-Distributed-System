#!/usr/bin/env python3
"""Tests for linearizability.py: hand-written histories with known answers,
then randomised small histories cross-checked against brute force.

    python3 scripts/test_linearizability.py
"""

import itertools
import random
import sys
import unittest

from linearizability import ABSENT, check_history, check_register, step


def op(kind, call, ret, result=None, value=None, key="k"):
    return {"key": key, "op": kind, "value": value, "result": result, "call": call, "ret": ret}


class HandWritten(unittest.TestCase):
    def test_sequential(self):
        h = [op("set", 0, 1, "OK", "a"), op("get", 2, 3, "a"), op("delete", 4, 5, "OK"),
             op("get", 6, 7, "NIL"), op("delete", 8, 9, "NIL")]
        self.assertEqual(check_register(h), "ok")

    def test_stale_read(self):
        # The write of b finished before the read began; reading a is stale.
        h = [op("set", 0, 1, "OK", "a"), op("set", 2, 3, "OK", "b"), op("get", 4, 5, "a")]
        self.assertEqual(check_register(h), "violation")

    def test_concurrent_read_may_see_either(self):
        for seen in ("a", "b"):
            h = [op("set", 0, 1, "OK", "a"), op("set", 2, 5, "OK", "b"), op("get", 3, 4, seen)]
            self.assertEqual(check_register(h), "ok", seen)

    def test_reads_cannot_go_back_in_time(self):
        # Two sequential reads during a concurrent write: new then old is impossible.
        h = [op("set", 0, 1, "OK", "a"), op("set", 2, 9, "OK", "b"),
             op("get", 3, 4, "b"), op("get", 5, 6, "a")]
        self.assertEqual(check_register(h), "violation")

    def test_indeterminate_write_may_apply_late(self):
        # A timed-out write can take effect long after it was sent.
        h = [op("set", 0, 1, "OK", "a"), op("set", 2, None, None, "b"),
             op("get", 10, 11, "a"), op("get", 12, 13, "b")]
        self.assertEqual(check_register(h), "ok")

    def test_indeterminate_write_may_never_apply(self):
        h = [op("set", 0, 1, "OK", "a"), op("set", 2, None, None, "b"), op("get", 10, 11, "a")]
        self.assertEqual(check_register(h), "ok")

    def test_indeterminate_write_cannot_apply_before_its_call(self):
        h = [op("get", 0, 1, "b"), op("set", 2, None, None, "b")]
        self.assertEqual(check_register(h), "violation")

    def test_indeterminate_write_applies_once(self):
        # b then a then b again would need the single write of b twice.
        h = [op("set", 0, 1, "OK", "a"), op("set", 2, None, None, "b"),
             op("get", 3, 4, "b"), op("set", 5, 6, "OK", "a"), op("get", 7, 8, "b")]
        self.assertEqual(check_register(h), "violation")

    def test_delete_result_must_match_state(self):
        h = [op("delete", 0, 1, "OK")]  # nothing to delete yet
        self.assertEqual(check_register(h), "violation")

    def test_keys_are_independent(self):
        h = [op("set", 0, 1, "OK", "a", key="x"), op("get", 2, 3, "NIL", key="y"),
             op("get", 4, 5, "a", key="x")]
        self.assertEqual(check_history(h)["result"], "ok")
        h.append(op("get", 6, 7, "a", key="y"))
        verdict = check_history(h)
        self.assertEqual(verdict["result"], "violation")
        self.assertEqual(verdict["bad_keys"], ["y"])


def brute_force(ops):
    """Tries every subset of indeterminate ops and every order that respects
    real time. Exponential: only for a handful of operations."""
    definite = [o for o in ops if o["ret"] is not None]
    maybe = [o for o in ops if o["ret"] is None and o["op"] != "get"]
    for r in range(len(maybe) + 1):
        for chosen in itertools.combinations(maybe, r):
            group = definite + list(chosen)
            for order in itertools.permutations(group):
                if not respects_real_time(order):
                    continue
                state, good = ABSENT, True
                for o in order:
                    good, state = step(state, o)
                    if not good:
                        break
                if good:
                    return "ok"
    return "violation"


def respects_real_time(order):
    for i, a in enumerate(order):
        for b in order[i + 1:]:
            if b["ret"] is not None and b["ret"] < a["call"]:
                return False
    return True


def random_history(rng, n):
    """A real execution (each op takes effect at a random instant inside its
    interval, some indeterminate ops never do), then maybe one corrupted output."""
    values = ["a", "b", "c"]
    ops = []
    for _ in range(n):
        call = rng.uniform(0, 10)
        ret = call + rng.uniform(0.1, 4)
        kind = rng.choice(["set", "set", "get", "get", "delete"])
        ops.append({"key": "k", "op": kind, "value": rng.choice(values) if kind == "set" else None,
                    "call": call, "ret": ret, "point": rng.uniform(call, ret),
                    "applies": True, "result": None})
    for o in ops:
        if o["op"] != "get" and rng.random() < 0.25:
            o["ret"] = None  # the client never heard back
            o["applies"] = rng.random() < 0.5
    state = ABSENT
    for o in sorted(ops, key=lambda o: o["point"]):
        if not o["applies"]:
            continue
        if o["op"] == "set":
            o["result"], state = "OK", o["value"]
        elif o["op"] == "get":
            o["result"] = "NIL" if state is ABSENT else state
        else:
            o["result"], state = ("NIL" if state is ABSENT else "OK"), ABSENT
    if rng.random() < 0.5:
        victim = rng.choice([o for o in ops if o["ret"] is not None] or ops)
        victim["result"] = rng.choice(values + ["NIL", "OK"])
    for o in ops:
        if o["ret"] is None:
            o["result"] = None
    return ops


class CrossCheck(unittest.TestCase):
    def test_against_brute_force(self):
        rng = random.Random(1234)
        counts = {"ok": 0, "violation": 0}
        for _ in range(3000):
            ops = random_history(rng, rng.randint(1, 6))
            expected = brute_force(ops)
            self.assertEqual(check_register(ops), expected, ops)
            counts[expected] += 1
        # Both outcomes must actually be exercised for the comparison to mean anything.
        self.assertGreater(counts["ok"], 500)
        self.assertGreater(counts["violation"], 500)


if __name__ == "__main__":
    sys.exit(0 if unittest.main(exit=False).result.wasSuccessful() else 1)
