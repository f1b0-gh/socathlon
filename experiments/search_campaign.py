"""Run one reproducible SOCathlon search cohort in fresh, capped services."""

import argparse
import json
import os
import sys
from dataclasses import dataclass
from itertools import permutations
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns


@dataclass
class Outcome:
    value: object
    query_id: str | None = None


def verify(actual, expected):
    if actual != expected:
        raise ValueError(
            f"Unexpected result: {str(actual)[:1000]} (expected {str(expected)[:1000]})"
        )


def measure(routes, expected, session, *, check_result=None):
    """Balance order across sessions; each three-route study uses every permutation twice."""
    names = list(routes)
    if len(names) == 3:
        orders = list(permutations(names))
    else:
        orders = [names[i:] + names[:i] for i in range(len(names))]
        orders += [o[::-1] for o in orders]
    if session == "B":
        orders.reverse()
    samples = []
    for iteration in range(-2, 12):
        for name in orders[iteration % len(orders)]:
            start = perf_counter_ns()
            outcome = routes[name]()
            elapsed = perf_counter_ns() - start
            if check_result is None:
                verify(outcome.value, expected)
                metrics = {}
            else:
                metrics = check_result(name, outcome.value, expected)
            samples.append(
                {
                    **metrics,
                    "route": name,
                    "iteration": iteration,
                    "wall_ns": elapsed,
                    "query_id": outcome.query_id,
                }
            )
    return samples


def add_counters(client, samples):
    client.raw("SYSTEM FLUSH LOGS")
    ids = [s["query_id"] for s in samples if s["query_id"]]
    if len(set(ids)) != len(ids):
        raise ValueError("Duplicate query ID")
    keys = ",".join("'" + q + "'" for q in ids)
    rows, _ = client.rows(
        "SELECT query_id, read_rows, projections, ProfileEvents['SelectedMarks'], "
        "ProfileEvents['EngineFileLikeReadFiles'], ProfileEvents['ParquetReadRowGroups'] "
        "FROM system.query_log WHERE type='QueryFinish' AND query_id IN (" + keys + ")"
    )
    counters = {
        r[0]: dict(
            zip(
                ("read_rows", "projections", "marks", "files", "groups"),
                r[1:],
                strict=True,
            )
        )
        for r in rows
    }
    verify(set(counters), set(ids))
    for s in samples:
        if s["query_id"]:
            s.update(counters[s["query_id"]])


def load_index(services, index, mappings, batches):
    settings = {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "refresh_interval": "-1",
        "index.queries.cache.enabled": False,
        "index.requests.cache.enable": False,
    }
    services.es_request(
        "PUT",
        "/" + index,
        {
            "settings": settings,
            "mappings": {"dynamic": "strict", "properties": mappings},
        },
    )
    count = 0
    for batch in batches:
        lines = []
        for doc in batch:
            lines.extend((json.dumps({"index": {"_id": str(count)}}), json.dumps(doc)))
            count += 1
        reply = services.es_request(
            "POST", "/" + index + "/_bulk", raw=("\n".join(lines) + "\n").encode()
        )
        verify(reply["errors"], False)
        verify(len(reply["items"]), len(batch))
    services.es_request("POST", "/" + index + "/_refresh")
    verify(
        services.es_request("POST", "/" + index + "/_forcemerge?max_num_segments=1")[
            "_shards"
        ]["failed"],
        0,
    )
    services.es_request("POST", "/" + index + "/_refresh")
    verify(services.es_request("GET", "/" + index + "/_count")["count"], count)
    return count


def search_hits(services, index, body):
    response = services.es_request(
        "POST",
        "/" + index + "/_search?request_cache=false&allow_partial_search_results=false",
        body,
    )
    verify(response["timed_out"], False)
    verify(response["_shards"]["failed"], 0)
    hits = response["hits"]["hits"]
    verify(response["hits"]["total"], {"relation": "eq", "value": len(hits)})
    return hits


def main():
    cli = argparse.ArgumentParser()
    cli.add_argument(
        "cohort",
        choices=[
            "broad",
            "url",
            "regex",
            "matrix_counts",
            "matrix_url",
            "matrix_regex",
        ],
    )
    cli.add_argument("--rsigma", required=True, type=Path)
    cli.add_argument("--converter", required=True, type=Path)
    cli.add_argument("--guard", required=True, type=Path)
    cli.add_argument("--output", required=True, type=Path)
    cli.add_argument("--session", required=True, choices=["A", "B"])
    args = cli.parse_args()
    sys.path.insert(0, str(args.rsigma.resolve() / "experimental/sql-performance"))
    sys.path.insert(1, str(args.rsigma.resolve() / "tests/performance"))
    from harness import Client
    from iceberg import Iceberg
    from matrix_counts import counts
    from matrix_url import url_matrix
    from search_regex import regex, regex_matrix
    from search_substrings import broad, url
    from storage_comparison import ComparisonServices

    cohorts = {
        "broad": broad,
        "url": url,
        "regex": regex,
        "matrix_counts": counts,
        "matrix_url": url_matrix,
        "matrix_regex": regex_matrix,
    }
    args.output.mkdir(exist_ok=True, parents=True)
    with TemporaryDirectory() as folder:
        out = Path(folder)
        with ComparisonServices(out) as services:
            client = Client(services)
            with Iceberg(services, client, out) as ice:
                result = cohorts[args.cohort](args, services, client, ice, out)
            result.update(
                engines=services.metadata,
                session=args.session,
                revision=os.environ["RSIGMA_REVISION"],
                workflow={
                    "repository": os.environ["GITHUB_REPOSITORY"],
                    "sha": os.environ["GITHUB_SHA"],
                    "run_id": os.environ["GITHUB_RUN_ID"],
                    "attempt": os.environ["GITHUB_RUN_ATTEMPT"],
                },
            )
    groups = {}
    for name in sorted({s["route"] for s in result["samples"]}):
        rows = [
            s["wall_ns"]
            for s in result["samples"]
            if s["route"] == name and s["iteration"] >= 0
        ]
        verify(len(rows), 12)
        groups[name] = median(rows) / 1e6
    result["median_ms"] = groups
    (args.output / (args.cohort + ".json")).write_text(
        json.dumps(result, indent=2) + "\n"
    )
    print(args.cohort, groups, flush=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
        f.write(
            f"### {args.cohort} (session {args.session})\n\n| Route | Median ms |\n|---|---:|\n"
        )
        f.writelines(f"| {k} | {v:.2f} |\n" for k, v in groups.items())
        f.write("\n")


if __name__ == "__main__":
    main()
