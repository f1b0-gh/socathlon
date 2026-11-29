"""Paired clocks must use all twelve matching trial numbers from each route."""

import unittest
from itertools import permutations

from search_campaign import Outcome, measure
from search_report import campaign_identity, compare, route_medians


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

    def test_identity_separates_retries_and_legacy_artifacts(self):
        workflow = {
            "repository": "org/benchmark",
            "sha": "abc",
            "run_id": "5",
            "attempt": "1",
        }
        run = {"revision": "engine", "workflow": workflow}
        attempt = run | {"workflow": workflow | {"attempt": "2"}}
        self.assertNotEqual(
            campaign_identity(run, False), campaign_identity(attempt, False)
        )
        legacy = {"revision": "engine"}
        with self.assertRaisesRegex(ValueError, "Missing workflow identity"):
            campaign_identity(legacy, False)
        self.assertNotEqual(
            campaign_identity(legacy, True), campaign_identity(run, True)
        )

    def test_reference_route_is_required_and_recomputed(self):
        routes = ("scan", "index", "lucene")
        samples = [
            {"route": route, "iteration": i, "wall_ns": 2_000_000}
            for route in routes
            for i in range(12)
        ]
        recorded = dict.fromkeys(routes, 2.0)
        report = {"samples": samples, "median_ms": recorded}
        self.assertEqual(route_medians(report, routes), recorded)
        with self.assertRaisesRegex(ValueError, "distinct measured trials of lucene"):
            route_medians(report | {"samples": samples[:-1]}, routes)
        with self.assertRaisesRegex(ValueError, "recorded medians"):
            route_medians(report | {"median_ms": recorded | {"lucene": 1.0}}, routes)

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
