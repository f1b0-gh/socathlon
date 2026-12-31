import unittest

from matrix_counts import COLD, HOT, check_counters, check_coverage, check_estimate
from search_campaign import Outcome, measure


class MixedCountsTests(unittest.TestCase):
    def test_pinned_estimate_records_error_and_rejects_a_different_group(self):
        exact = [(100_000_000, "many", 500_000)]
        observed = [(100_000_000, "many", 500_412)]
        routes = {"rsigma_ch": lambda: Outcome(observed)}
        samples = measure(routes, exact, "A", check_result=check_estimate)
        self.assertEqual(len(samples), 14)
        for sample in samples:
            self.assertEqual(sample["observed_estimate"], 500_412)
            self.assertEqual(sample["estimate_error"], 412)
        observed[0] = (100_000_000, "other", 500_412)
        with self.assertRaises(ValueError):
            measure(routes, exact, "A", check_result=check_estimate)

    def test_disjoint_complete_source_ids(self):
        self.assertEqual(set(HOT) | set(COLD), set(range(8)))
        self.assertFalse(set(HOT) & set(COLD))
        for residues in (HOT, COLD):
            inventory = [[r, 2, 2, r, r + 8] for r in residues]
            check_coverage(inventory, residues, 16)
            for column in (0, 1, 2, 3, 4):
                corrupted = [row[:] for row in inventory]
                corrupted[0][column] += 1
                with self.assertRaises(ValueError):
                    check_coverage(corrupted, residues, 16)

    def test_every_mixed_sample_requires_both_physical_reads(self):
        sample = {
            "route": "mixed",
            "marks": 30,
            "files": 2,
            "groups": 2,
            "read_rows": 1_000_000,
            "projections": [],
        }
        check_counters([sample])
        for counter in ("marks", "files", "groups"):
            with self.assertRaises(ValueError):
                check_counters([sample | {counter: 0}])
        with self.assertRaises(ValueError):
            check_counters([sample | {"projections": ["counts_by_e"]}])

    def test_reported_projection_requires_eight_rows(self):
        sample = {
            "route": "projected",
            "marks": 1,
            "files": 0,
            "groups": 0,
            "read_rows": 8,
            "projections": ["events.counts_by_e"],
        }
        check_counters([sample])
        for change in ({"marks": 0}, {"read_rows": 1_000_000}, {"projections": []}):
            with self.assertRaises(ValueError):
                check_counters([sample | change])


if __name__ == "__main__":
    unittest.main()
