import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import bench
import controls
import bundle
from models import DetectionCase, HuntCase, TriageCase, EngineReport
from pydantic import ValidationError


class ProtocolTests(unittest.TestCase):
    def test_fixture_rejects_unknown_fields_and_coercion(self):
        value = json.loads((controls.WORKLOADS / "triage/case.json").read_text())
        for patch_data in ({"page_size": "2"}, {"page_size": 0}, {"tenant": "a"}):
            with self.subTest(patch_data=patch_data), self.assertRaises(ValidationError):
                TriageCase.model_validate_json(json.dumps(value | patch_data))

    def test_corrupt_bundle_is_rejected_before_installation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "rsigma-performance").write_bytes(b"changed")
            info = bundle.Bundle(
                format=1, target="cpython-3.13.13-linux-x86_64",
                prepared=bundle.Receipt(revision=bundle.REVISION, binary_sha256="a" * 64,
                                        rustc="test", python="test", packages=[]),
                files={"rsigma-performance": "a" * 64},
            )
            (root / "bundle.json").write_text(info.model_dump_json())
            with patch.object(bundle, "require_target"), patch.object(subprocess, "Popen", side_effect=AssertionError):
                with self.assertRaisesRegex(ValueError, "checksum"):
                    bundle.install(root, root / "restored")
            self.assertFalse((root / "restored").exists())

    def test_all_reference_answers(self):
        controls.verify()

    def test_changed_event_crosses_boundary(self):
        case = json.loads((controls.WORKLOADS / "event-count/case.json").read_text())
        case["events"][1]["ts_unix_ms"] = 9999
        result = controls.event_count(DetectionCase.model_validate(case))
        self.assertEqual(result[0].bucket_start_unix_ms, 0)
        self.assertEqual(result[0].ordered_event_ids, ["e01", "e02"])

    def test_search_keeps_overlapping_indicators_and_views(self):
        case = HuntCase.model_validate_json((controls.WORKLOADS / "ioc-search/case.json").read_bytes())
        matches = controls.ioc_search(case)
        self.assertEqual(sum(row[0] == "a" for row in matches), 4)
        case.site = "lyon"
        self.assertEqual(controls.ioc_search(case), [("c", "i1", "host"), ("c", "i2", "host")])

    def test_page_boundary_does_not_drop_tied_timestamps(self):
        case = TriageCase.model_validate_json((controls.WORKLOADS / "triage/case.json").read_bytes())
        case.page_size = 1
        self.assertEqual([p[0][1] for p in controls.triage(case)], list("abcd"))

    def test_aggregate_report_rejects_duplicate_sample(self):
        profiles = {}
        for name in ("contains", "count", "distinct_exact", "distinct_hll"):
            routes = ["hot", "pin", "catalogue"]
            if name != "distinct_exact":
                routes.append("pysigma_esql")
            if name == "contains":
                routes.append("pysigma_lucene")
            profiles[name] = dict(queries=dict.fromkeys(routes), executions=[
                dict(route=r, iteration=i, warmup=i == 0, wall_ns=1) for r in routes for i in (0, 1)
            ])
        sample_report = dict(complete=True, rows=8192, layout={"name": "time256k"},
                             sessions=[dict(complete=True, profiles=profiles)])
        bench.validate_report(EngineReport.model_validate(sample_report), "smoke")
        profiles["count"]["queries"]["hot"] = {"sql": "private-engine-text"}
        public = bench.public_medians(EngineReport.model_validate(sample_report))
        self.assertEqual(public[0]["count"]["hot"], 0.000001)
        self.assertNotIn("private-engine-text", json.dumps(public))
        profiles["count"]["executions"][0]["query_id"] = "private-query-id"
        samples = bench.public_samples(EngineReport.model_validate(sample_report))
        self.assertEqual(samples[0]["count"][0], {
            "route": "hot", "iteration": 0, "warmup": True, "wall_ns": 1,
        })
        self.assertEqual(samples[0]["count"][1]["warmup"], False)
        self.assertNotIn("private", json.dumps(samples))
        rows = profiles["count"]["executions"]
        rows[-1] = rows[0]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            bench.validate_report(EngineReport.model_validate(sample_report), "smoke")

    def test_reference_rule_rejects_sliding_windows(self):
        selection = {"name": "selected", "detection": {"selection": {"E": "attack"},
                                                      "condition": "selection"}}
        with self.assertRaisesRegex(ValueError, "Sigma rule"):
            controls.verify_sigma(selection, {"id": "rule", "correlation": {"window": "sliding"}},
                                  "rule")

    def test_plan_has_no_external_process(self):
        with patch.object(sys, "argv", ["bench.py", "plan"]), patch("builtins.print") as printed:
            with patch.object(subprocess, "Popen", side_effect=AssertionError):
                bench.main()
        self.assertEqual(json.loads(printed.call_args.args[0]), bench.plan("smoke"))

    def test_profile_arguments_match_declared_counts(self):
        for profile, counts in bench.PROFILES.items():
            with self.subTest(profile=profile):
                args = bench.launch_args(Path("/build"), Path("/evidence"), profile)
                for key, count in counts.items():
                    self.assertEqual(args[args.index("--" + key) + 1], str(count))
                self.assertEqual(args[args.index("--layout") + 1], bench.plan(profile)["layout"])


if __name__ == "__main__":
    unittest.main()
