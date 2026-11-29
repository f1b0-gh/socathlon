import re
import unittest

from search_regex import EXACT, REGEX, SIGMA_PATTERN, check_access, corpus


class RegexMatrixTests(unittest.TestCase):
    def test_whole_term_mapping_preserves_original_ascii_search(self):
        archive, hot = corpus()
        self.assertEqual([len(archive), len(hot)], [12000, 1009])
        self.assertEqual(EXACT, r"match(msg, '\\d+/v[12]/\\d+')")
        for row in archive + hot:
            text = row["msg"]
            self.assertEqual(
                bool(re.fullmatch(SIGMA_PATTERN, text)),
                bool(re.search(REGEX, text, re.ASCII)),
            )

    def test_access_rejects_wrong_physical_tier(self):
        hot = {"marks": 3, "groups": 0, "files": 0, "read_rows": 100}
        pin = {"marks": 0, "groups": 4, "files": 2, "read_rows": 100}
        mixed = pin | {"marks": 3}
        for tier, valid in (("hot", hot), ("pin", pin), ("mixed", mixed)):
            check_access(tier, valid)
            for invalid in (hot, pin, mixed):
                if invalid != valid:
                    with self.assertRaises(ValueError):
                        check_access(tier, invalid)


if __name__ == "__main__":
    unittest.main()
