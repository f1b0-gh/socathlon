"""Dense scalar counts and the protected, selective URL occurrence fixture."""

import json
import subprocess
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from time import perf_counter_ns

from iceberg_guard_bench import query
from iceberg_guard_fixture import bind, prepare_data
from iceberg_guard_plan import compile_rules, index_field, planner
from search_campaign import (
    Outcome,
    add_counters,
    load_index,
    measure,
    search_hits,
    verify,
)


def broad(args, services, client, ice, out):
    import run_storage_comparison as campaign
    from cases import BASE
    from execution import execute
    from iceberg_tuning import LAYOUTS

    case_name = "contains"
    small = campaign.prepare(services, ice, client, out, 8, LAYOUTS["time256k"])
    case, routes, refusals = campaign.route_queries(args.converter, case_name, small)
    admitted = campaign.admit_routes(
        services, case, case_name, routes, small, 4, refusals
    )
    verify(
        set(admitted),
        {"hot", "catalogue", "pin", "pysigma_ch", "pysigma_esql", "pysigma_lucene"},
    )
    source = campaign.prepare(
        services, ice, client, out, 1_000_000, LAYOUTS["time256k"]
    )
    case, routes, _ = campaign.route_queries(args.converter, case_name, source)
    verify(
        sorted(client.rows("SELECT E,count() FROM events GROUP BY E")[0]),
        sorted([p["E"], 125000] for p in BASE),
    )
    request = dict(routes["hot"]["count_query"]["request"])
    request["pipelines"] = [Path(__file__).with_name("count-by-e.yml").read_text()]
    compiled = json.loads(
        subprocess.check_output(
            [args.converter], input=json.dumps(request).encode(), timeout=60
        )
    )
    (group,) = compiled["queries"]
    verify(compiled["optimized"], True)
    verify(group["warnings"], [])
    (sql,) = group["sql"]
    projected = {
        "queries": [sql],
        "settings": compiled["settings"],
        "result_shape": "detection_count",
    }
    start = perf_counter_ns()
    client.raw(
        "ALTER TABLE events ADD PROJECTION counts_by_e (SELECT E, count() GROUP BY E)"
    )
    client.raw(
        "ALTER TABLE events MATERIALIZE PROJECTION counts_by_e SETTINGS mutations_sync=2"
    )
    build_ns = perf_counter_ns() - start
    bytes_on_disk = client.rows(
        "SELECT sum(bytes_on_disk) FROM system.projection_parts WHERE active AND database=currentDatabase() AND table='events'"
    )[0][0][0]
    if bytes_on_disk <= 0:
        raise ValueError("Missing projection parts")

    def base(name):
        actual, sample = campaign.timed(services, case, routes[name], source)
        return Outcome(actual, sample.get("query_id"))

    def projected_count():
        services.query_settings = {"optimize_use_projections": 1}
        actual, _ = execute(services, case, "rsigma_ch", projected)
        return Outcome(actual, services.last_query_id)

    names = ["hot", "pin", "pysigma_ch", "pysigma_esql", "pysigma_lucene"]
    operations = {name: partial(base, name) for name in names}
    operations["projection"] = projected_count
    samples = measure(operations, 500000, args.session)
    add_counters(client, samples)
    for sample in samples:
        if sample["route"] in ("projection", "hot"):
            optimized = sample["route"] == "projection"
            verify(bool(sample["projections"]), optimized)
            verify(sample["read_rows"], 8 if optimized else 1_000_000)
    return {
        "samples": samples,
        "build_ns": build_ns,
        "bytes_on_disk": bytes_on_disk,
        "expected_count": 500000,
        "projection_sql": sql,
        "source_snapshot": source["snapshot"],
        "input_sha256": source["elastic_input_sha256"],
        "routes": {
            n: routes[n].get("count_query", routes[n]["compiled"]) for n in names
        },
    }


def elastic_document(row):
    # Preserve the raw URL. The wildcard field needs the fixture's Unicode
    # lowercase semantics, including ATTACK in part 2.
    raw = row["url"]
    return row | {"url_wildcard": None if raw is None else raw.lower()}


def elastic_url_bodies(generated):
    def scoped(predicate):
        filters = [
            predicate,
            {"term": {"site": "paris"}},
            {"range": {"ts_ms": {"gte": 1000, "lt": 2000}}},
        ]
        return {
            "size": 1000,
            "track_total_hits": True,
            "_source": False,
            "sort": ["occurrence", "event_id"],
            "query": {"bool": {"filter": filters}},
        }

    native = {"wildcard": {"url_wildcard": {"value": "*attack*"}}}
    return scoped(generated), scoped(native)


@contextmanager
def url_routes(args, services, client, ice, out, *, elastic_index="url-bench"):
    import pyarrow.parquet as pq
    from conversion import python_conversion

    data = out / "data"
    files, oracles = prepare_data(data, 1_000_000)
    oracle = oracles["url-attack"]
    verify(len(oracle), 144)
    pin = bind(client, ice, data, files, 1_000_000)
    rule = compile_rules(args.converter, pin)["url-attack"]
    arguments, costs = index_field(args.guard, data, out, pin, "url")

    def batches():
        for path in sorted(data.glob("*.parquet")):
            for batch in pq.ParquetFile(path).iter_batches(batch_size=2000):
                yield [elastic_document(row) for row in batch.to_pylist()]

    mapping = {k: {"type": "long"} for k in ("occurrence", "event_id", "ts_ms")}
    mapping.update(
        site={"type": "keyword"},
        host={"type": "keyword"},
        url={"type": "keyword", "normalizer": "lowercase"},
        url_wildcard={"type": "wildcard"},
    )
    start = perf_counter_ns()
    verify(load_index(services, elastic_index, mapping, batches()), 1_000_000)
    load_ns = perf_counter_ns() - start
    (compiled,) = python_conversion("pysigma_lucene", rule["rule"])
    body, wildcard = elastic_url_bodies(compiled["query"])

    def elastic(request):
        hits = search_hits(services, elastic_index, request)
        return Outcome([r["sort"] for r in hits])

    options = dict(rule["settings"], **pin["settings"])

    def lake(guard=None):
        rows, stats = client.rows(query(rule["predicate"], guard), options)
        return Outcome(rows, stats["query_id"])

    with planner(args.guard, arguments) as plan:
        expected_guard = plan("url", "attack")
        if not expected_guard:
            raise ValueError("No selective file guard")

        def indexed():
            current = plan("url", "attack")
            verify(current, expected_guard)
            return lake(current)

        # Part 2 contains the Kelvin-sign match; part 7 is intentionally uncovered.
        verify(
            [sum(n // 125000 == part for n, _ in oracle) for part in (0, 2, 7)],
            [48, 48, 48],
        )
        evidence = {
            "expected": oracle,
            "index_costs": costs,
            "files": files,
            "snapshot": pin["snapshot_id"],
            "sql": query(rule["predicate"], expected_guard),
            "elastic_body": body,
            "elastic_wildcard_body": wildcard,
            "elastic_mapping": mapping,
            "elastic_load_ns": load_ns,
        }
        routes = {
            "scan": lake,
            "index": indexed,
            "lucene": partial(elastic, body),
            "wildcard": partial(elastic, wildcard),
        }
        yield routes, evidence, pin, rule


def verify_url_scans(samples):
    for sample in samples:
        if sample["route"] in ("scan", "index"):
            verify(sample["files"], 3 if sample["route"] == "index" else 8)


def url(args, services, client, ice, out):
    with url_routes(args, services, client, ice, out) as (routes, evidence, _, _):
        samples = measure(routes, evidence["expected"], args.session)
    add_counters(client, samples)
    verify_url_scans(samples)
    return dict(evidence, samples=samples)
