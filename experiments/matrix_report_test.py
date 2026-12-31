"""Check both hosts' admissions and timing evidence before rendering a matrix."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from matrix_report import COHORTS, summarize


def write_inputs(root):
    for label in "AB":
        folder = root / f"search-{label}"
        folder.mkdir()
        for name, (key, required, optional) in COHORTS.items():
            refused = (
                {"pysigma_esql": "fixture refusal"} if name == "matrix_url" else {}
            )
            routes = sorted(required | optional - set(refused))
            ns = 2_000_000 if label == "A" else 3_000_000
            run = {
                "session": label,
                "revision": "engine",
                "workflow": {
                    "repository": "repo",
                    "sha": "commit",
                    "run_id": "7",
                    "attempt": "1",
                },
                key: "fixture",
                "samples": [
                    {"route": route, "iteration": i, "wall_ns": ns}
                    for i in range(12)
                    for route in routes
                ],
                "median_ms": dict.fromkeys(routes, ns / 1e6),
                "unsupported": refused,
            }
            if name == "matrix_counts":
                run["oracles"] = {"distinct_exact": [[100_000_000, "many", 500_000]]}
                for sample in run["samples"]:
                    if sample["route"].startswith("distinct_approx_"):
                        sample["observed_estimate"] = 499_000
            (folder / (name + ".json")).write_text(json.dumps(run))


class MatrixReportTests(unittest.TestCase):
    def test_estimate_error_uses_selected_ids_and_rejects_missing_estimates(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            write_inputs(root)
            counts = summarize(root)["matrix_counts"]
            hot = counts["estimate_errors"]["A"]["distinct_approx_hot"]
            self.assertEqual(
                hot,
                {
                    "exact": 500_000,
                    "estimate": 499_000,
                    "error": -1000,
                    "error_pct": -0.2,
                },
            )
            path = root / "search-A/matrix_counts.json"
            run = json.loads(path.read_text())
            sample = next(s for s in run["samples"] if "observed_estimate" in s)
            del sample["observed_estimate"]
            path.write_text(json.dumps(run))
            with self.assertRaisesRegex(ValueError, "estimate"):
                summarize(root)

    def test_both_hosts_must_measure_the_declared_wildcard_field(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            write_inputs(root)
            for label in "AB":
                path = root / f"search-{label}/matrix_url.json"
                run = json.loads(path.read_text())
                run["elastic_mapping"] = {"url_wildcard": {"type": "wildcard"}}
                run["elastic_wildcard_body"] = {
                    "query": {"wildcard": {"url_wildcard": "*attack*"}}
                }
                path.write_text(json.dumps(run))
                with self.assertRaisesRegex(ValueError, "missing or unexpected"):
                    summarize(root)
                run["samples"].extend(
                    {"route": "wildcard", "iteration": i, "wall_ns": 1_000_000}
                    for i in range(12)
                )
                run["median_ms"]["wildcard"] = 1.0
                path.write_text(json.dumps(run))
            ranges = summarize(root)["matrix_url"]["median_ranges_ms"]
            self.assertEqual(ranges["wildcard"], [1, 1])

    def test_measured_and_refused_routes_have_disjoint_evidence(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            write_inputs(root)
            url = summarize(root)["matrix_url"]
            self.assertEqual(url["median_ranges_ms"]["mixed"], [2, 3])
            self.assertNotIn("pysigma_esql", url["median_ranges_ms"])
            self.assertEqual(set(url["unsupported"]["pysigma_esql"]), {"A", "B"})
            path = root / "search-B" / "matrix_url.json"
            report = json.loads(path.read_text())
            report["unsupported"].clear()
            path.write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, "missing or unexpected routes"):
                summarize(root)

    def test_spliced_workflow_or_tampered_median_fails(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            write_inputs(root)
            path = root / "search-B" / "matrix_regex.json"
            report = json.loads(path.read_text())
            for field, patch, reason in [
                ("workflow", {"attempt": "2"}, "different session or workflow"),
                ("median_ms", {"hot": 40}, "disagree with recorded medians"),
            ]:
                with self.subTest(field=field):
                    path.write_text(json.dumps(report | {field: report[field] | patch}))
                    with self.assertRaisesRegex(ValueError, reason):
                        summarize(root)
