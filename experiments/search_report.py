"""Compare completed search-A and search-B artifacts from one measurement campaign."""

import argparse
import json
from pathlib import Path
from statistics import median


def trials(report, route):
    measured = [
        s for s in report["samples"] if s["route"] == route and s["iteration"] >= 0
    ]
    measured.sort(key=lambda s: s["iteration"])
    if [s["iteration"] for s in measured] != list(range(12)):
        raise ValueError(f"Expected twelve distinct measured trials of {route}")
    return measured


def compare(report, baseline, candidate):
    base, change = trials(report, baseline), trials(report, candidate)
    deltas = [
        (a["wall_ns"] - b["wall_ns"]) / 1e6 for a, b in zip(base, change, strict=True)
    ]
    base_ms = median(s["wall_ns"] for s in base) / 1e6
    change_ms = median(s["wall_ns"] for s in change) / 1e6
    return {
        "baseline_ms": base_ms,
        "candidate_ms": change_ms,
        "median_reduction_pct": 100 * (base_ms - change_ms) / base_ms,
        "paired_median_saved_ms": median(deltas),
        "faster_pairs": sum(delta > 0 for delta in deltas),
    }


def route_medians(run, routes):
    if {s["route"] for s in run["samples"]} != set(routes):
        raise ValueError("Search artifact has missing or unexpected routes")
    medians = {
        route: median(s["wall_ns"] for s in trials(run, route)) / 1e6
        for route in routes
    }
    if medians != run["median_ms"]:
        raise ValueError("Search samples disagree with recorded medians")
    return medians


def campaign_identity(run, allow_legacy):
    workflow = run.get("workflow")
    if workflow is None and allow_legacy:
        return (run["revision"],)
    keys = ("repository", "sha", "run_id", "attempt")
    if not isinstance(workflow, dict) or any(not workflow.get(k) for k in keys):
        raise ValueError("Missing workflow identity in search artifact")
    return (run["revision"], *(workflow[k] for k in keys))


def wildcard_routes(run):
    """Earlier URL campaigns loaded only the normalized keyword field."""
    mapping = run.get("elastic_mapping", {})
    if "url_wildcard" not in mapping and "elastic_wildcard_body" not in run:
        return set()
    if mapping.get("url_wildcard") != {"type": "wildcard"} or not run.get(
        "elastic_wildcard_body"
    ):
        raise ValueError("Incomplete Elasticsearch wildcard setup")
    return {"wildcard"}


def campaign(artifacts, *, allow_legacy=False):
    output = {}
    origins = set()
    for cohort, control, candidate, references, identity in (
        (
            "broad",
            "hot",
            "projection",
            ("pin", "pysigma_ch", "pysigma_esql", "pysigma_lucene"),
            "input_sha256",
        ),
        ("url", "scan", "index", ("lucene",), "files"),
        ("regex", "exact", "guard", ("lucene",), "source_hash"),
    ):
        runs = [
            json.loads(
                (artifacts / ("search-" + session) / (cohort + ".json")).read_text()
            )
            for session in ("A", "B")
        ]
        origins.update(campaign_identity(run, allow_legacy) for run in runs)
        if len(origins) != 1:
            raise ValueError(
                "Search artifacts belong to different revisions or workflow runs"
            )
        first, second = runs
        if [r["session"] for r in runs] != ["A", "B"] or first[identity] != second[
            identity
        ]:
            raise ValueError(f"{cohort} sessions differ in source or revision")
        routes = (control, candidate, *references)
        if cohort == "url":
            extra = wildcard_routes(first)
            if extra != wildcard_routes(second):
                raise ValueError("URL mappings differ between sessions")
            routes += tuple(extra)
        comparisons = {}
        for run in runs:
            medians = route_medians(run, routes)
            comparison = compare(run, control, candidate)
            comparison["median_ms"] = medians
            if cohort == "regex":
                exact, guarded = trials(run, control), trials(run, candidate)
                prunes = all(
                    g["marks"] < e["marks"] for e, g in zip(exact, guarded, strict=True)
                )
                comparison["fewer_hot_marks"] = prunes
                comparison["qualifies"] = (
                    prunes
                    and comparison["faster_pairs"] >= 9
                    and comparison["paired_median_saved_ms"] > 0
                )
            elif cohort == "broad":
                comparison["qualifies"] = (
                    run["expected_count"] == 500_000
                    and comparison["median_reduction_pct"] > 0
                    and all(
                        s["read_rows"] == 8 and s["projections"]
                        for s in trials(run, candidate)
                    )
                    and all(s["read_rows"] == 1_000_000 for s in trials(run, control))
                )
            comparisons[run["session"]] = comparison
        output[cohort] = {
            "sessions": comparisons,
            "median_ranges_ms": {
                route: sorted(s["median_ms"][route] for s in comparisons.values())
                for route in routes
            },
        }
    return output


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("artifacts", type=Path)
    cli.add_argument(
        "--legacy",
        action="store_true",
        help="Read early artifacts that lack an embedded GitHub workflow identity",
    )
    args = cli.parse_args()
    print(json.dumps(campaign(args.artifacts, allow_legacy=args.legacy), indent=2))
