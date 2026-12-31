"""Generated counts over disjoint MergeTree rows and a pinned Iceberg snapshot."""

import hashlib
import json
from dataclasses import replace
from functools import partial
from pathlib import Path
from time import perf_counter_ns
from unittest.mock import patch

from search_campaign import Outcome, add_counters, load_index, measure, verify

ROWS = 1_000_000
# The four time-ordered files each contain two complete residue classes.
HOT = (0, 1, 4, 5)
COLD = (2, 3, 6, 7)
ALL = tuple(range(8))
MATCHES = (0, 1, 3, 6)
INPUTS = {
    "base": "473ce6101153c14100d8c6c22ed8f09cb96bb86d81043b62b48ec29af3ec3497",
    "wide": "b0460fda8f36e276f7dedf8e8a99e184d7bd7d5022e7e8c8ca54a568908ec3c0",
}
# wide_event sets Value = id. Every eight rows have four selected, unique IDs.
EXACT_DISTINCT = ROWS // len(ALL) * len(MATCHES)
# Engine-specific regression checks only. The report scores against EXACT_DISTINCT.
PINNED_ESTIMATES = {"rsigma_ch": 500_412, "pysigma_esql": 503_015}


def wide_event(index):
    from cases import event

    return event(index) | {"User": "many", "Value": index}


def check_coverage(rows, residues, size):
    # Each residue has exactly this many possible distinct integers between the
    # two endpoints. Together the four statistics prove the full ID set and multiplicity.
    verify(size % 8, 0)
    verify(rows, [[r, size // 8, size // 8, r, size - 8 + r] for r in residues])


def inventory(client, relation, settings, residues, size):
    sql = (
        "SELECT modulo(id, 8) AS pattern, count(), uniqExact(id), min(id), max(id) "
        f"FROM {relation} GROUP BY pattern ORDER BY pattern"
    )
    rows, _ = client.rows(sql, settings)
    check_coverage(rows, residues, size)
    return rows


def index_corpus(services, make_event, size):
    from storage import MAPPING

    digest = hashlib.sha256()

    def batches():
        for start in range(0, size, 2000):
            rows = [make_event(i) for i in range(start, min(start + 2000, size))]
            for row in rows:
                line = json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n"
                digest.update(line.encode())
            yield rows

    verify(
        load_index(
            services, "rsigma-bench", MAPPING["mappings"]["properties"], batches()
        ),
        size,
    )
    return digest.hexdigest()


def prepare(args, services, client, ice, out, corpus, size):
    import storage_comparison as storage
    from cases import event
    from common import CASES_BY_NAME
    from iceberg_access import inspect_manifest
    from iceberg_layout import bind_fixture, prepare_layout
    from iceberg_tuning import LAYOUTS

    make_event = event if corpus == "base" else wide_event
    # The name separates Iceberg tables and S3 keys. The physical layout matches
    # the four-file time256k controls in the existing comparison.
    layout = replace(LAYOUTS["time256k"], name="matrix_" + corpus)
    with patch.object(storage, "event", make_event):
        source = prepare_layout(ice, client, out / corpus, size, layout)
    input_hash = index_corpus(services, make_event, size)
    verify(input_hash, INPUTS[corpus])
    full = source["binding"]
    options = {"iceberg_snapshot_id": str(source["snapshot"])}
    hot = "events" if corpus == "base" else "wide_events"
    hot_part, cold_part, union = (
        f"matrix_{corpus}_{suffix}" for suffix in ("hot", "cold", "mixed")
    )

    # Create a second immutable Iceberg table from only files 1 and 3. Its query
    # can read at most the cold half. The MergeTree half contains the other IDs.
    paths = [
        f"s3://warehouse/staging/{source['table']}-{part}.parquet" for part in (1, 3)
    ]
    archive = cold_part + "_source"
    ice.import_files(paths, archive)
    document = ice.observe("namespaces/logs/tables/" + archive)
    meta = document["metadata"]
    schema = next(
        s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"]
    )
    metrics = storage.verify_manifest(
        schema, inspect_manifest(client, meta), {p: source["files"][p] for p in paths}
    )
    pin = bind_fixture(client, document, cold_part, cold_part + "_collection")
    client.raw(
        f"CREATE TABLE {hot} ENGINE=MergeTree ORDER BY id AS SELECT * FROM {full}",
        options,
    )
    client.raw(f"OPTIMIZE TABLE {hot} FINAL")
    client.raw(
        f"CREATE TABLE {hot_part} ENGINE=MergeTree ORDER BY id AS SELECT * FROM {hot} "
        f"WHERE modulo(id, 8) IN {HOT}"
    )
    client.raw(f"OPTIMIZE TABLE {hot_part} FINAL")
    union_sql = f"SELECT * FROM {hot_part} UNION ALL SELECT * FROM {cold_part}"
    client.raw(f"CREATE VIEW {union} AS {union_sql}", pin)

    tables = {"hot": (hot, {}), "cold": (full, options), "mixed": (union, pin)}
    legs = tables | {"hot_half": (hot_part, {}), "cold_half": (cold_part, pin)}
    coverage = {}
    for name, (table, settings) in legs.items():
        residues = {"hot_half": HOT, "cold_half": COLD}.get(name, ALL)
        proof = inventory(client, table, settings, residues, size)
        compiled = storage.compile_rsigma(
            args.converter, CASES_BY_NAME["contains"], "default", table, "exact"
        )
        (identity_sql,) = compiled["queries"]
        matching = inventory(
            client,
            "(" + identity_sql + ")",
            settings | dict(compiled["settings"]),
            [r for r in residues if r in MATCHES],
            size,
        )
        if corpus == "wide":
            invalid = client.rows(
                f"SELECT countIf(Value != id OR User != 'many') FROM {table}", settings
            )[0]
            verify(invalid, [[0]])
        coverage[name] = {
            "rows": proof,
            "selected": matching,
            "identity_query": compiled,
        }
    return tables, {
        "rows": size,
        "input_sha256": input_hash,
        "schema": source["schema"],
        "layout": source["layout"],
        "files": source["files"],
        "full_snapshot": source["snapshot"],
        "full_metadata": source["document"]["metadata-location"],
        "half_snapshot": meta["current-snapshot-id"],
        "half_metadata": document["metadata-location"],
        "half_manifest": metrics,
        "union_sql": union_sql,
        "coverage": coverage,
    }


def build_projection(client, table, corpus):
    if corpus == "base":
        name = "counts_by_e"
        select = "SELECT E, count() GROUP BY E"
    else:
        name = "p_distinct"
        select = (
            "SELECT `@timestamp`, E, User, uniqCombined64(17)(Value), uniqExact(Value), count() "
            "GROUP BY `@timestamp`, E, User"
        )
    start = perf_counter_ns()
    client.raw(f"ALTER TABLE {table} ADD PROJECTION {name} ({select})")
    client.raw(
        f"ALTER TABLE {table} MATERIALIZE PROJECTION {name} SETTINGS mutations_sync=2"
    )
    build_ns = perf_counter_ns() - start
    size = client.rows(
        "SELECT sum(bytes_on_disk) FROM system.projection_parts WHERE active AND "
        f"database=currentDatabase() AND table='{table}'"
    )[0][0][0]
    if size <= 0:
        raise ValueError(f"No materialized parts for {table}.{name}")
    return {
        "name": name,
        "definition": select,
        "bytes_on_disk": size,
        "build_ns": build_ns,
    }


def routes_for(binary, workload, tables):
    import storage_comparison as storage
    from common import CASES_BY_NAME
    from conversion import convert

    case_name = {"broad": "contains", "grouped": "count"}.get(workload, "distinct")
    mode = "hll" if workload == "distinct_approx" else "exact"
    case = CASES_BY_NAME[case_name]

    def compile_table(table):
        return storage.compile_rsigma(
            binary, case, "default", table, mode, direct_count=case_name == "contains"
        )

    routes = {
        name: {
            "engine": "rsigma_ch",
            "compiled": compile_table(table),
            "settings": options,
        }
        for name, (table, options) in tables.items()
    }
    if workload != "grouped":
        table = tables["hot"][0]
        if workload == "broad":
            pipeline = Path(__file__).with_name("count-by-e.yml").read_text()
            with patch.object(
                storage, "detection_count_pipeline", return_value=pipeline
            ):
                compiled = compile_table(table)
        else:
            compiled = routes["hot"]["compiled"]
        routes["projected"] = {
            "engine": "rsigma_ch",
            "compiled": compiled,
            "settings": {"optimize_use_projections": 1},
        }
    references = {
        "broad": ("pysigma_ch", "pysigma_esql", "pysigma_lucene"),
        "grouped": ("pysigma_esql",),
        "distinct_exact": (),
        "distinct_approx": ("pysigma_esql",),
    }
    for engine in references[workload]:
        name = {"pysigma_esql": "esql", "pysigma_lucene": "lucene"}.get(engine, engine)
        routes[name] = {
            "engine": engine,
            "compiled": convert(case, engine, binary, 0, 1),
            "settings": {},
        }
    return case, routes


def check_counters(samples):
    for sample in samples:
        tier = sample["route"]
        if tier in ("lucene", "esql"):
            continue
        verify(sample["marks"] > 0, tier in ("hot", "mixed", "projected", "pysigma_ch"))
        for field in ("files", "groups"):
            verify(sample[field] > 0, tier in ("cold", "mixed"))
        verify(bool(sample["projections"]), tier == "projected")
        if tier in ("hot", "pysigma_ch", "projected"):
            verify(sample["read_rows"], 8 if tier == "projected" else ROWS)


def check_estimate(engine, actual, oracle):
    (bucket, group, exact), = oracle
    verify(actual, [(bucket, group, PINNED_ESTIMATES[engine])])
    estimate = actual[0][2]
    return {"observed_estimate": estimate, "estimate_error": estimate - exact}


def run_workload(args, services, client, workload, tables):
    from cases import expected
    from execution import execute

    case, routes = routes_for(args.converter, workload, tables)
    approximate = workload == "distinct_approx"
    oracle = (
        [(100_000_000, "many", EXACT_DISTINCT)]
        if workload in ("distinct_exact", "distinct_approx")
        else expected(case, ROWS)
    )

    def check_route(name, actual, expected):
        return check_estimate(routes[name]["engine"], actual, expected)

    def run(name):
        route = routes[name]
        engine = route["engine"]
        services.query_settings = route["settings"]
        actual, _ = execute(services, case, engine, route["compiled"])
        return Outcome(
            actual, services.last_query_id if engine.endswith("_ch") else None
        )

    samples = measure(
        {name: partial(run, name) for name in routes},
        oracle,
        args.session,
        check_result=check_route if approximate else None,
    )
    add_counters(client, samples)
    check_counters(samples)
    for sample in samples:
        tier = sample["route"]
        sample["route"] = workload + "_" + tier
    return (
        samples,
        {workload + "_" + name: route for name, route in routes.items()},
        oracle,
    )


def counts(args, services, client, ice, out):
    samples, routes, sources, oracles = [], {}, {}, {}
    for corpus, workloads in (
        ("base", ("broad", "grouped")),
        ("wide", ("distinct_exact", "distinct_approx")),
    ):
        if corpus == "wide":
            services.es_request("DELETE", "/rsigma-bench")
        tables, sources[corpus] = prepare(
            args, services, client, ice, out, corpus, ROWS
        )
        sources[corpus]["projection"] = build_projection(
            client, tables["hot"][0], corpus
        )
        for workload in workloads:
            data, compiled, oracles[workload] = run_workload(
                args, services, client, workload, tables
            )
            samples.extend(data)
            routes.update(compiled)
    services.query_settings = {}
    hashes = {name: source["input_sha256"] for name, source in sources.items()}
    return {
        "samples": samples,
        "routes": routes,
        "sources": sources,
        "oracles": oracles,
        "pinned_estimates": PINNED_ESTIMATES,
        "input_sha256": hashlib.sha256(
            json.dumps(hashes, sort_keys=True).encode()
        ).hexdigest(),
    }
