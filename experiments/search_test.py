"""Paired clocks must use all twelve matching trial numbers from each route."""

import unittest
from itertools import permutations

from search_campaign import Outcome, measure
from search_report import compare


class SearchTrialsTests(unittest.TestCase):
    def test_measured_orders_are_balanced(self):
        for session in ("A", "B"):
            names = ["scan", "index", "lucene"]
            routes = dict.fromkeys(names, lambda: Outcome(144))
            samples = measure(routes, 144, session)
            orders = [
                tuple(s["route"] for s in samples if s["iteration"] == i)
                for i in range(12)
            ]
            self.assertCountEqual(orders, list(permutations(names)) * 2)

    def test_pair_by_iteration_and_ignore_warmups(self):
        baseline = [
            {"route": "scan", "iteration": i, "wall_ns": (i + 4) * 1_000_000}
            for i in range(-2, 12)
        ]
        guarded = [
            s | {"route": "guard", "wall_ns": s["wall_ns"] - 1_000_000}
            for s in reversed(baseline)
        ]
        result = compare({"samples": baseline + guarded}, "scan", "guard")
        self.assertEqual(result["paired_median_saved_ms"], 1)
        self.assertEqual(result["faster_pairs"], 12)
        with self.assertRaisesRegex(ValueError, "distinct measured trials"):
            compare({"samples": baseline + guarded + [guarded[0]]}, "scan", "guard")


if __name__ == "__main__":
    unittest.main()
