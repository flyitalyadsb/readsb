#!/usr/bin/env python3
"""python3 .github/scripts/test_promote.py"""
import os
import sys
import unittest

os.environ.setdefault("IMAGE", "ghcr.io/flyitalyadsb/readsb")
os.environ.update({"SOAK_HOURS": "20", "MIN_RATIO": "0.85", "MAX_DATA_AGE_S": "30"})
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import promote  # noqa: E402

NOW = 1_800_000_000.0
BUILT = NOW - 30 * 3600  # the canary image, built before B restarted on it
COMMIT = "ebc1bc589f5a6e97bfa8267d1fb2f951f4df086b"


def cell(commit="ebc1bc5", hours=21, aircraft=13000, mps=160000.0, age=1.0, excluded=True):
    return {"readsb_commit": commit, "readsb_started": NOW - hours * 3600,
            "aircraft": aircraft, "messages_per_s": mps, "data_age_s": age, "exclude_dbflags_ok": excluded}


class Decide(unittest.TestCase):
    def test_promotes_a_canary_that_held_up(self):
        verdict, _ = promote.decide(COMMIT, {"a": cell(commit="0123abc"), "b": cell()}, NOW, BUILT)
        self.assertEqual(verdict, "promote")

    def test_waits_while_not_deployed_or_still_soaking(self):
        self.assertEqual(promote.decide(COMMIT, {"a": cell(), "b": cell(commit="0123abc")}, NOW, BUILT)[0], "wait")
        self.assertEqual(promote.decide(COMMIT, {"a": cell(), "b": cell(hours=3)}, NOW, BUILT)[0], "wait")

    def test_waits_when_a_cell_is_missing(self):
        self.assertEqual(promote.decide(COMMIT, {"a": None, "b": cell()}, NOW, BUILT)[0], "wait")
        self.assertEqual(promote.decide(COMMIT, {"a": cell(), "b": None}, NOW, BUILT)[0], "wait")
        self.assertEqual(promote.decide(COMMIT, None, NOW, BUILT)[0], "wait")

    def test_fails_when_b_falls_behind_or_goes_stale(self):
        for b in (cell(aircraft=9000), cell(mps=100000.0), cell(age=400.0), cell(age=None)):
            verdict, reason = promote.decide(COMMIT, {"a": cell(), "b": b}, NOW, BUILT)
            self.assertEqual(verdict, "fail", reason)

    def test_a_canary_that_does_not_drop_ladd_pia_with_exclude_dbflags_is_never_promoted(self):
        # exclude_dbflags=12 must drop LADD/PIA aircraft: false fails, unknown waits.
        verdict, reason = promote.decide(COMMIT, {"a": cell(), "b": cell(excluded=False)}, NOW, BUILT)
        self.assertEqual(verdict, "fail", reason)
        self.assertIn("exclude_dbflags", reason)
        for unknown in (None, "maybe"):
            b = cell(excluded=unknown) if unknown is not None else {k: v for k, v in cell().items()
                                                                     if k != "exclude_dbflags_ok"}
            verdict, _ = promote.decide(COMMIT, {"a": cell(), "b": b}, NOW, BUILT)
            self.assertEqual(verdict, "wait" if unknown is None else "fail", unknown)
        # Cell A's own value does not matter: only the canary is judged.
        self.assertEqual(promote.decide(COMMIT, {"a": cell(excluded=None), "b": cell()}, NOW, BUILT)[0], "promote")

    def test_a_rebuild_of_the_same_commit_waits_until_b_restarted_on_it(self):
        # Weekly rebuild: same commit, new image. B still on the old image
        # started 21 h ago, before the rebuild 2 h ago: not deployed yet.
        verdict, reason = promote.decide(COMMIT, {"a": cell(), "b": cell(hours=21)}, NOW, NOW - 2 * 3600)
        self.assertEqual(verdict, "wait", reason)
        self.assertEqual(promote.decide(COMMIT, {"a": cell(), "b": cell()}, NOW, None)[0], "wait")

    def test_a_small_gap_between_cells_is_normal(self):
        # Measured 2026-10-23: B 12,445 aircraft against A 13,261 (-6%).
        verdict, _ = promote.decide(COMMIT, {"a": cell(aircraft=13261), "b": cell(aircraft=12445)}, NOW, BUILT)
        self.assertEqual(verdict, "promote")


if __name__ == "__main__":
    unittest.main(verbosity=2)


class CanaryCell(unittest.TestCase):
    """CANARY_CELL picks which cells.json entry runs `canary` (b, then the dedicated canary)."""

    def test_reads_the_configured_cell(self):
        old = promote.CANARY_CELL
        try:
            promote.CANARY_CELL = "canary"
            cells = {"a": cell(commit="0123abc"), "b": cell(commit="0123abc"), "canary": cell()}
            self.assertEqual(promote.decide(COMMIT, cells, NOW, BUILT)[0], "promote")
            self.assertEqual(promote.decide(COMMIT, {"a": cell(), "b": cell()}, NOW, BUILT)[0], "wait")
        finally:
            promote.CANARY_CELL = old
