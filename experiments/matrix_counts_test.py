import unittest

from matrix_counts import COLD, HOT, check_counters, check_coverage


class MixedCountsTests(unittest.TestCase):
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
