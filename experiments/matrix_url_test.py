"""Check source boundaries, query scope and admission without service startup."""

import sqlite3
import unittest
from contextlib import closing

from iceberg_guard_fixture import event, hits
from matrix_url import PART_SIZE, PARTS, SPLIT, admit_reference, mixed_queries
from search_campaign import Outcome


class UrlMatrixTests(unittest.TestCase):
    def test_mixed_returns_both_disjoint_ordered_occurrence_sets(self):
        paths = {
            f"part-{p}.parquet": f"s3://warehouse/staging/part-{p}.parquet"
            for p in range(PARTS)
        }
        rows = [event(part, i, PART_SIZE) for part in range(PARTS) for i in range(16)]
        expected = list(map(tuple, hits(rows, "url", "attack")))
        schema = "(occurrence INTEGER, event_id INTEGER, site TEXT, ts_ms INTEGER, host TEXT, url TEXT, _path TEXT)"
        with closing(sqlite3.connect(":memory:")) as db:
            db.create_function(
                "fold", 1, lambda s: s.lower() if s is not None else None
            )
            for table in ("events", "guard_events"):
                db.execute(f"CREATE TABLE {table} {schema}")
                db.executemany(
                    f"INSERT INTO {table} VALUES(?, ?, ?, ?, ?, ?, ?)",
                    [
                        (*row, paths[f"part-{row[0] // PART_SIZE}.parquet"])
                        for row in rows
                    ],
                )
            hot, mixed, branches = mixed_queries(
                {"paths": paths}, "instr(fold(url), 'attack') > 0"
            )
            self.assertEqual(db.execute(hot).fetchall(), expected)
            self.assertEqual(db.execute(mixed).fetchall(), expected)
            self.assertEqual(
                db.execute(branches["hot"]).fetchall(),
                [p for p in expected if p[0] < SPLIT],
            )
            self.assertEqual(
                db.execute(branches["pin"]).fetchall(),
                [p for p in expected if p[0] >= SPLIT],
            )

    def test_equal_counts_with_duplicate_pair_do_not_enter_timing(self):
        routes, unsupported = {}, {}
        expected = [[4, 2], [5, 2]]
        admit_reference(
            "candidate",
            lambda: Outcome([[4, 2], [4, 2]]),
            expected,
            routes,
            unsupported,
        )
        self.assertFalse(routes)
        self.assertEqual(unsupported["candidate"]["missing"], [(5, 2)])
        self.assertEqual(unsupported["candidate"]["extra"], [(4, 2)])
