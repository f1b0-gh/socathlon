"""Audit the archived comparisons without provisioning benchmark services."""

import hashlib
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "experiments"))

from bench import public_medians, validate_report
from iceberg_guard_bench import CASES, result_hash, summaries
from matrix_report import summarize
from models import EngineReport
from search_report import campaign


def read(path):
    return json.loads(path.read_text())


class EvidenceTests(unittest.TestCase):
    def test_archive_checksums(self):
        expected = {}
        for line in (RESULTS / "SHA256SUMS").read_text().splitlines():
            digest, path = line.split("  ")
            expected[path] = digest
        actual = {
            str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in RESULTS.rglob("*.json")
        }
        self.assertEqual(expected, actual)

    def test_local_and_hosted_count_inputs_and_medians(self):
        local = read(RESULTS / "local-20261128.json")
        report = EngineReport.model_validate(local)
        validate_report(report, "campaign")
        hosted = RESULTS / "46283182256"
        campaign(hosted, allow_legacy=True)
        for label, session, medians in zip(
            "AB", local["sessions"], public_medians(report), strict=True
        ):
            profiles = session["profiles"]
            self.assertEqual(medians, {k: v["medians_ms"] for k, v in profiles.items()})
            broad = read(hosted / f"search-{label}/broad.json")
            self.assertEqual(session["input_sha256"], broad["input_sha256"])
            for key, value in session["engines"].items():
                self.assertEqual(value, broad["engines"][key])
            for route in ("hot", "pysigma_lucene"):
                queries = broad["routes"][route]["queries"]
                encoded = json.dumps(queries, sort_keys=True, separators=(",", ":"))
                self.assertEqual(
                    hashlib.sha256(encoded.encode()).hexdigest(),
                    profiles["contains"]["queries"][route],
                )

    def test_iceberg_pairs_and_identities(self):
        directory = RESULTS / "46246420986"
        expected = read(directory / "corpus.json")["expected"]
        sessions = read(directory / "summary.json")
        self.assertEqual(len(sessions), 2)
        for number, summary in enumerate(sessions, 1):
            folder = directory / f"session-{number}"
            samples = read(folder / "samples-with-counters.json")
            self.assertEqual(len(samples), len(CASES) * 9 * 2)
            for name, field, literal, _ in CASES:
                ids = expected[f"{field}-{literal}"]
                digest = result_hash(ids)
                for route in ("exact", "candidate"):
                    rows = [s for s in samples if s["case"] == name and s["route"] == route]
                    self.assertEqual([s["iteration"] for s in rows], list(range(9)))
                    for s in rows:
                        self.assertEqual(s["warmup"], s["iteration"] < 2)
                        self.assertEqual(s["identity_sha256"], digest)
                        self.assertEqual(s["identities"], len(ids))
            self.assertEqual(summaries(samples), summary)
            self.assertEqual(summary, read(folder / "summary.json"))

    def test_matrix_hosts(self):
        summarize(RESULTS / "46290512796")
