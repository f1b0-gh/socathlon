"""Recompute the matched route matrix from two GitHub session artifacts."""

import argparse
import json
from pathlib import Path

from search_report import campaign_identity, route_medians

COUNT_ROUTES = {
    "broad": ("hot", "cold", "mixed", "projected", "pysigma_ch", "esql", "lucene"),
    "grouped": ("hot", "cold", "mixed", "esql"),
    "distinct_exact": ("hot", "cold", "mixed", "projected"),
    "distinct_approx": ("hot", "cold", "mixed", "projected", "esql"),
}
PYSIGMA = {"pysigma_ch", "pysigma_esql"}
# Each optional backend must supply either all twelve admitted samples or a refusal.
COHORTS = {
    "matrix_counts": (
        "input_sha256",
        {f"{case}_{tier}" for case, tiers in COUNT_ROUTES.items() for tier in tiers},
        set(),
    ),
    "matrix_url": ("files", {"hot", "mixed", "scan", "index", "lucene"}, PYSIGMA),
    "matrix_regex": (
        "source_hash",
        {"hot", "pin", "exact", "guard", "lucene"},
        PYSIGMA | {"pysigma_lucene", "rsigma_hot", "rsigma_pin", "rsigma_mixed"},
    ),
}


def summarize(artifacts):
    origin = None
    output = {}
    for cohort, (identity, required, optional) in COHORTS.items():
        sessions = {}
        for label in ("A", "B"):
            path = artifacts / f"search-{label}" / f"{cohort}.json"
            run = json.loads(path.read_text())
            signature = campaign_identity(run, allow_legacy=False)
            if run["session"] != label or (origin is not None and signature != origin):
                raise ValueError(f"{path} belongs to a different session or workflow")
            origin = signature
            refused = run.get("unsupported", {})
            if not set(refused) <= optional or not all(refused.values()):
                raise ValueError(f"Invalid refusal in {path}")
            routes = required | (optional - set(refused))
            medians = route_medians(run, routes)
            sessions[label] = (run, medians, refused)
        a, b = sessions.values()
        if a[0][identity] != b[0][identity] or a[1].keys() != b[1].keys():
            raise ValueError(f"{cohort} input or admission differs between hosts")
        output[cohort] = {
            "median_ranges_ms": {r: sorted((a[1][r], b[1][r])) for r in sorted(a[1])},
            "sessions": {k: v[1] for k, v in sessions.items()},
            "unsupported": {r: {k: v[2][r] for k, v in sessions.items()} for r in a[2]},
        }
    return output


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("artifacts", type=Path)
    print(json.dumps(summarize(cli.parse_args().artifacts), indent=2))
