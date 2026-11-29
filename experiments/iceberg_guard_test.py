import unittest

from iceberg_guard_fixture import event, hits, verify_ids


class OccurrenceTests(unittest.TestCase):
    def test_kelvin_scope_and_nulls(self):
        rows = [
            (11, 5, "paris", 1000, "KATTACK", None),
            (12, 5, "paris", 1999, "ATTACK", ""),
            (13, 6, "paris", 2000, "ATTACK", "ATTACK"),
            (14, 7, "lyon", 1500, "ATTACK", "ATTACK"),
            (15, 7, "paris", 999, "ATTACK", "ATTACK"),
        ]
        self.assertEqual(hits(rows, "host", "attack"), [[11, 5], [12, 5]])
        self.assertEqual(hits(rows, "url", "attack"), [])

    def test_full_identity_rejects_equal_counts_and_duplicate_loss(self):
        expected = [[11, 5], [12, 5], [13, 6]]
        for bad in ([[11, 5], [13, 6]], [[11, 5], [11, 5], [13, 6]]):
            with self.assertRaises(ValueError):
                verify_ids(bad, expected)

    def test_cohorts_include_mixed_and_unindexed_occurrences(self):
        # Parts 1 and 2 are independently mixed for host and URL. Part 7 has no proof.
        for part, field in ((1, "host"), (2, "url"), (7, "host"), (7, "url")):
            rows = [event(part, offset, 128) for offset in range(128)]
            found = hits(rows, field, "attack")
            self.assertIn([part * 128 + 4, (part * 128 + 4) // 2], found)
        for part in range(8):
            rows = [event(part, offset, 128) for offset in range(128)]
            for field in ("host", "url"):
                self.assertTrue(hits(rows, field, "beacon"))


if __name__ == "__main__":
    unittest.main()
