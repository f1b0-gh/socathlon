"""Measure one public direct-Iceberg candidate policy against the exact Sigma expression."""

import argparse
import hashlib
import json
import os
import platform
import sys
import time
from contextlib import ExitStack
from pathlib import Path
from statistics import median

from iceberg_guard_fixture import (
    FIELDS,
    LITERALS,
    SCOPE,
    bind,
    digest,
    prepare_data,
    save,
    verify_ids,
)
from iceberg_guard_plan import compile_rules, index_field, planner

CASES = [(f"{field}-{literal}", field, literal, field) for field in FIELDS for literal in LITERALS]
CASES.append(("host-no-proof", "host", "attack", "absent"))
PROFILE_EVENTS = (
    "EngineFileLikeReadFiles",
    "ParquetReadRowGroups",
    "S3ReadRequestsCount",
    "ReadBufferFromS3Bytes",
    "UserTimeMicroseconds",
    "SystemTimeMicroseconds",
)


def query(predicate, guard):
    filters = f"{SCOPE} AND ({predicate})"
    if guard is not None:
        filters = f"({guard}) AND {filters}"
    return f"SELECT occurrence, event_id FROM guard_events WHERE {filters} ORDER BY occurrence, event_id"


def result_hash(values):
    return hashlib.sha256(json.dumps(values, separators=(",", ":")).encode()).hexdigest()


def attach_counters(client, samples):
    counters = client.counters()
    if counters["status"] != "available":
        raise ValueError(f"Query log unavailable: {counters}")
    rows = {row[0]: row for row in counters["rows"]}
    for sample in samples:
        _, elapsed, read_rows, read_bytes, memory, events = rows[sample["query_id"]]
        metrics = {k: events.get(k, 0) for k in PROFILE_EVENTS}
        if any(metrics[k] <= 0 for k in PROFILE_EVENTS[:3]):
            raise ValueError(f"Missing direct Iceberg physical work for {sample['query_id']}: {metrics}")
        sample.update(
            server_ms=elapsed,
            read_rows=read_rows,
            read_bytes=read_bytes,
            memory_bytes=memory,
            physical=metrics,
        )


def summaries(samples):
    result = {}
    for name, *_ in CASES:
        timings = [s for s in samples if s["case"] == name and not s["warmup"]]
        by_route = {
            route: [s for s in timings if s["route"] == route] for route in ("exact", "candidate")
        }
        exact, candidate = by_route.values()
        result[name] = {
            "identities": exact[0]["identities"],
            "paired_median_saved_ms": median(
                (a["elapsed_ns"] - b["elapsed_ns"]) / 1e6 for a, b in zip(exact, candidate, strict=True)
            ),
        }
        for route, values in by_route.items():
            result[name][route] = {
                "median_ms": median(v["elapsed_ns"] for v in values) / 1e6,
                "planning_ms": median(v["planning_ns"] for v in values) / 1e6,
                "files": median(v["physical"]["EngineFileLikeReadFiles"] for v in values),
                "row_groups": median(v["physical"]["ParquetReadRowGroups"] for v in values),
                "s3_bytes": median(v["physical"]["ReadBufferFromS3Bytes"] for v in values),
            }
        result[name]["gain_percent"] = 100 * (
            1 - result[name]["candidate"]["median_ms"] / result[name]["exact"]["median_ms"]
        )
    return result


def measure(args, session, client, pin, expected, rules, planners, out):
    from harness import Query

    samples, plans = [], {}
    with (out / "samples.jsonl").open("w") as log:
        for name, field, literal, indexed_field in CASES:
            values = expected[f"{field}-{literal}"]
            rule = rules[f"{field}-{literal}"]
            options = dict(rule["settings"], **pin["settings"])
            guard = planners[indexed_field](field, literal)
            selective = literal == "attack" and field == indexed_field
            if (guard is not None) != selective:
                raise ValueError(f"Unexpected pruning decision for {name}: {guard}")
            plans[name] = {}
            for route, extra in (("exact", None), ("candidate", guard)):
                sql = query(rule["predicate"], extra)
                plans[name][route] = {
                    "sql": sql,
                    "settings": options,
                    "explain": client.plans(Query(sql, options)),
                }
            save(out / "plans.json", plans)
            for iteration in range(args.warmups + args.samples):
                order = (
                    ["exact", "candidate"] if (session + iteration) % 2 == 0 else ["candidate", "exact"]
                )
                for position, route in enumerate(order):
                    start = time.perf_counter_ns()
                    actual_guard = (
                        planners[indexed_field](field, literal) if route == "candidate" else None
                    )
                    planned = time.perf_counter_ns()
                    rows, stats = client.rows(query(rule["predicate"], actual_guard), options)
                    finished = time.perf_counter_ns()
                    sample = {
                        "case": name,
                        "route": route,
                        "iteration": iteration,
                        "position": position,
                        "warmup": iteration < args.warmups,
                        "query_id": stats["query_id"],
                        "elapsed_ns": finished - start,
                        "planning_ns": planned - start if route == "candidate" else 0,
                        "identities": len(rows),
                        "identity_sha256": result_hash(rows),
                    }
                    if route == "candidate" and actual_guard != guard:
                        raise ValueError(f"Guard changed on an immutable snapshot: {sample}")
                    try:
                        verify_ids(rows, values)
                    except ValueError:
                        save(
                            out / "mismatch.json", {"sample": sample, "expected": values, "actual": rows}
                        )
                        raise
                    samples.append(sample)
                    log.write(json.dumps(sample) + "\n")
                    log.flush()
    attach_counters(client, samples)
    save(out / "samples-with-counters.json", samples)
    return summaries(samples)


def run_session(args, number, data, files, expected):
    from harness import Client
    from iceberg import Iceberg, fixture
    from iceberg_runner import IcebergServices

    out = args.output / f"session-{number + 1}"
    out.mkdir()
    with IcebergServices(out) as services:
        client = Client(services)
        with Iceberg(services, client, out) as ice:
            start = time.perf_counter_ns()
            pin = bind(client, ice, data, files, args.rows)
            costs = {"import_and_binding_ns": time.perf_counter_ns() - start}
            save(out / "snapshot.json", pin)
            settings, _ = client.rows(
                "SELECT name, value FROM system.settings WHERE name IN "
                "('max_threads', 'max_memory_usage', 'max_execution_time', 'use_query_cache', "
                "'use_query_condition_cache', 'use_uncompressed_cache', 'enable_filesystem_cache', "
                "'compile_expressions', 'min_count_to_compile_expression') ORDER BY name"
            )
            save(
                out / "engine.json",
                {
                    "settings": dict(settings),
                    "object_store": fixture.S3_IMAGE,
                    "catalogue": fixture.CATALOG_IMAGE,
                    "loader": fixture.ICE_IMAGE,
                },
            )
            rules = compile_rules(args.converter, pin)
            save(out / "rules.json", rules)
            with ExitStack() as stack:
                planners = {}
                for field in FIELDS:
                    arguments, costs[field] = index_field(args.guard, data, out, pin, field)
                    start = time.perf_counter_ns()
                    planners[field] = stack.enter_context(planner(args.guard, arguments))
                    planners[field](field, "attack")
                    costs[field]["startup_and_first_plan_ns"] = time.perf_counter_ns() - start
                    if field == "host":
                        absent = [arguments[0], out / "unavailable.puffin", arguments[2]]
                        start = time.perf_counter_ns()
                        planners["absent"] = stack.enter_context(planner(args.guard, absent))
                        if planners["absent"]("host", "attack") is not None:
                            raise ValueError("Missing sidecar did not retain the entire snapshot")
                        costs["absent_startup_and_first_plan_ns"] = time.perf_counter_ns() - start
                save(out / "preparation.json", costs)
                result = measure(args, number, client, pin, expected, rules, planners, out)
    save(out / "summary.json", result)
    return result


def run(args):
    sys.path.insert(0, str(args.rsigma / "experimental/sql-performance"))
    args.output.mkdir(parents=True, exist_ok=False)
    data = args.output / "data"
    start = time.perf_counter_ns()
    files, expected = prepare_data(data, args.rows)
    save(
        args.output / "corpus.json",
        {
            "rows": args.rows,
            "files": files,
            "expected": expected,
            "generation_ns": time.perf_counter_ns() - start,
        },
    )
    save(
        args.output / "environment.json",
        {
            "kernel": platform.release(),
            "cpu_count": os.cpu_count(),
            "python": sys.version,
            "guard_sha256": digest(args.guard),
            "converter_sha256": digest(args.converter),
            "warmups": args.warmups,
            "samples": args.samples,
            "sessions": args.sessions,
            "github": {
                k: os.environ[k]
                for k in (
                    "GITHUB_RUN_ID",
                    "GITHUB_RUN_ATTEMPT",
                    "GITHUB_SHA",
                    "RSIGMA_REVISION",
                    "ImageOS",
                    "ImageVersion",
                )
                if k in os.environ
            },
        },
    )
    result = [run_session(args, i, data, files, expected) for i in range(args.sessions)]
    save(args.output / "summary.json", result)
    summary = [
        "## Iceberg wildcard candidate",
        "",
        "| Session | Case | Matches | Exact ms | Candidate ms | Gain | Paired ms saved | Files exact / candidate |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for i, session in enumerate(result, 1):
        for name, case in session.items():
            a, b = case["exact"], case["candidate"]
            summary.append(
                f"| {i} | {name} | {case['identities']} | {a['median_ms']:.2f} | "
                f"{b['median_ms']:.2f} | {case['gain_percent']:.1f}% | "
                f"{case['paired_median_saved_ms']:.2f} | {a['files']:g} / {b['files']:g} |"
            )
    summary += [
        "",
        (
            "Medians include planning IPC, SQL execution, transfer and JSON decoding. "
            "Sorted occurrence and event identities matched the independent oracle on every execution. "
            "Artifact includes all timings, plans, query-log counters and preparation costs."
        ),
    ]
    (args.output / "summary.md").write_text("\n".join(summary) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("rsigma", "guard", "converter", "output"):
        parser.add_argument("--" + argument, required=True, type=lambda p: Path(p).resolve())
    for argument, default in (("rows", 1_000_000), ("sessions", 2), ("warmups", 2), ("samples", 7)):
        parser.add_argument("--" + argument, type=int, default=default)
    run(parser.parse_args())
