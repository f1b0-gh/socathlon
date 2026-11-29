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


def campaign(artifacts):
    output = {}
    for cohort, control, candidate, identity in (
        ("broad", "hot", "projection", "input_sha256"),
        ("url", "scan", "index", "files"),
        ("regex", "exact", "guard", "source_hash"),
    ):
        runs = [
            json.loads(
                (artifacts / ("search-" + session) / (cohort + ".json")).read_text()
            )
            for session in ("A", "B")
        ]
        first, second = runs
        if (
            [r["session"] for r in runs] != ["A", "B"]
            or first["revision"] != second["revision"]
            or first[identity] != second[identity]
        ):
            raise ValueError(f"{cohort} sessions differ in source or revision")
        comparisons = {}
        for run in runs:
            comparison = compare(run, control, candidate)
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
        output[cohort] = comparisons
    return output


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("artifacts", type=Path)
    print(json.dumps(campaign(cli.parse_args().artifacts), indent=2))
