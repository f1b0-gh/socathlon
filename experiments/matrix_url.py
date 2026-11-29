"""Measure full occurrence identities across hot, mixed and searchable URL stores."""

from collections import Counter
from functools import partial
from time import perf_counter_ns

from iceberg_guard_fixture import PARTS, SCOPE
from search_campaign import Outcome, add_counters, measure, verify
from search_substrings import url_routes, verify_url_scans

SIZE = 1_000_000
PART_SIZE = SIZE // PARTS
SPLIT = 2 * PART_SIZE
COLUMNS = "occurrence, event_id"
ORDER = " ORDER BY occurrence, event_id"
HOT_DDL = (
    "CREATE TABLE events (occurrence Int64, event_id Int64, site String, ts_ms Int64, "
    "host Nullable(String), url Nullable(String), "
    "url_folded Nullable(String) MATERIALIZED lowerUTF8(url)) ENGINE=MergeTree ORDER BY occurrence"
)


def sql_rows(client, sql, options=None):
    rows, stats = client.rows(sql, options)
    return Outcome(rows, stats["query_id"])


def prepare_hot(client, pin):
    started = perf_counter_ns()
    client.raw(HOT_DDL)
    client.raw(
        "INSERT INTO events (occurrence, event_id, site, ts_ms, host, url) "
        "SELECT occurrence, event_id, site, ts_ms, host, url FROM guard_events",
        pin["settings"],
    )
    build_ns = perf_counter_ns() - started
    schema = dict(
        client.rows(
            "SELECT name, type FROM system.columns "
            "WHERE database=currentDatabase() AND table='events'"
        )[0]
    )
    verify(schema["url"], pin["schema"]["url"])
    verify(schema["url_folded"], schema["url"])
    folded_bytes = client.rows(
        "SELECT sum(column_data_compressed_bytes) FROM system.parts_columns WHERE active "
        "AND database=currentDatabase() AND table='events' AND column='url_folded'"
    )[0][0][0]
    # The half-open occurrence cut must coincide with complete immutable files.
    audit = (
        "SELECT _path, count(), uniqExact(occurrence), min(occurrence), max(occurrence) "
        "FROM guard_events GROUP BY _path ORDER BY _path"
    )
    rows, _ = client.rows(audit, pin["settings"])
    verify(
        rows,
        sorted(
            [
                pin["paths"][f"part-{part}.parquet"],
                PART_SIZE,
                PART_SIZE,
                part * PART_SIZE,
                (part + 1) * PART_SIZE - 1,
            ]
            for part in range(PARTS)
        ),
    )
    verify(
        client.rows(
            "SELECT count(), uniqExact(occurrence), min(occurrence), max(occurrence) FROM events"
        )[0],
        [[SIZE, SIZE, 0, SIZE - 1]],
    )
    on_disk = client.rows(
        "SELECT sum(bytes_on_disk) FROM system.parts WHERE active "
        "AND database=currentDatabase() AND table='events'"
    )[0][0][0]
    return {
        "build_ns": build_ns,
        "bytes_on_disk": on_disk,
        "ddl": HOT_DDL,
        "folded_compressed_bytes": folded_bytes or None,
        "schema": schema,
    }


def mixed_queries(pin, predicate):
    lake_paths = [pin["paths"][f"part-{part}.parquet"] for part in range(2, PARTS)]
    # bind() has reconciled these exact owned fixture URIs with the pinned manifest.
    paths = ", ".join(f"'{path}'" for path in lake_paths)
    predicate = f"{SCOPE} AND ({predicate})"
    hot = f"SELECT {COLUMNS} FROM events WHERE {predicate}"
    lake = f"SELECT {COLUMNS} FROM guard_events WHERE {predicate}"
    branches = {
        "hot": f"{hot} AND occurrence >= 0 AND occurrence < {SPLIT}",
        "pin": f"{lake} AND occurrence >= {SPLIT} AND occurrence < {SIZE} AND _path IN ({paths})",
    }
    union = " UNION ALL ".join(branches.values())
    return hot + ORDER, f"SELECT {COLUMNS} FROM ({union})" + ORDER, branches


def esql_rows(services, statement):
    body = services.es_request("POST", "/_query", {"query": statement})
    verify(body.get("is_partial", False), False)
    verify([c["name"] for c in body["columns"]], ["occurrence", "event_id"])
    return Outcome(body["values"])


def refusal(actual, oracle):
    if actual == oracle:
        return None
    expected_pairs = Counter(map(tuple, oracle))
    actual_pairs = Counter(map(tuple, actual))
    return {
        "status": "semantic_mismatch",
        "expected_count": len(oracle),
        "observed_count": len(actual),
        "missing": list((expected_pairs - actual_pairs).elements()),
        "extra": list((actual_pairs - expected_pairs).elements()),
        "actual": actual,
    }


def mapped_clickhouse(rule):
    from sigma.backends.clickhouse import ClickhouseBackend
    from sigma.collection import SigmaCollection
    from sigma.processing.pipeline import ProcessingPipeline

    mapping = ProcessingPipeline.from_dict(
        {
            "name": "Stored lowercase URL",
            "priority": 1,
            "transformations": [
                {"type": "field_name_mapping", "mapping": {"url": "url_folded"}}
            ],
        }
    )
    backend = ClickhouseBackend(table_name="events", processing_pipeline=mapping)
    (sql,) = backend.convert(SigmaCollection.from_yaml(rule))
    return sql


def url_matrix(args, services, client, ice, out):
    from conversion import python_conversion

    # The pinned pySigma Elasticsearch pipeline emits FROM rsigma-bench.
    with url_routes(args, services, client, ice, out, elastic_index="rsigma-bench") as (
        routes,
        evidence,
        pin,
        rule,
    ):
        oracle = evidence["expected"]
        options = dict(rule["settings"], **pin["settings"])
        hot_storage = prepare_hot(client, pin)
        hot, mixed, branches = mixed_queries(pin, rule["predicate"])
        routes["hot"] = partial(sql_rows, client, hot, rule["settings"])
        routes["mixed"] = partial(sql_rows, client, mixed, options)
        branch_counts = {}
        for tier, branch in branches.items():
            expected = [pair for pair in oracle if (pair[0] < SPLIT) == (tier == "hot")]
            verify(sql_rows(client, branch + ORDER, options).value, expected)
            branch_counts[tier] = len(expected)
        verify(branch_counts, {"hot": 48, "pin": 96})
        mixed_plan, _ = client.raw("EXPLAIN indexes=1 " + mixed, options)

        raw = {
            name: python_conversion(name, rule["rule"])[0]
            for name in ("pysigma_ch", "pysigma_esql")
        }
        raw["pysigma_ch_folded"] = mapped_clickhouse(rule["rule"])
        statements = {
            key: f"SELECT {COLUMNS} FROM ({raw[key]}) WHERE {SCOPE}" + ORDER
            for key in ("pysigma_ch", "pysigma_ch_folded")
        }
        statements.update(
            {
                "pysigma_esql": raw["pysigma_esql"]
                + ' | WHERE site == "paris" AND ts_ms >= 1000 AND ts_ms < 2000'
                " | KEEP occurrence, event_id | SORT occurrence, event_id | LIMIT 1000",
            }
        )
        raw_result = sql_rows(client, statements["pysigma_ch"]).value
        raw_refusal = refusal(raw_result, oracle)
        routes["pysigma_ch"] = partial(
            sql_rows, client, statements["pysigma_ch_folded"]
        )
        verify(routes["pysigma_ch"]().value, oracle)
        esql = partial(esql_rows, services, statements["pysigma_esql"])
        esql_refusal = refusal(esql().value, oracle)
        unsupported = {}
        if esql_refusal:
            unsupported["pysigma_esql"] = esql_refusal
        else:
            routes["pysigma_esql"] = esql
        samples = measure(routes, oracle, args.session)

    add_counters(client, samples)
    verify_url_scans(samples)
    for sample in samples:
        if sample["route"] == "mixed":
            verify(sample["files"], PARTS - 2)
            if sample["groups"] <= 0 or sample["marks"] <= 0:
                raise ValueError(
                    f"Missing physical MergeTree or Parquet reads: {sample}"
                )
        if sample["route"] in ("hot", "pysigma_ch"):
            verify(sample["files"], 0)
            if sample["marks"] <= 0:
                raise ValueError(f"Missing MergeTree reads: {sample}")
    evidence.update(
        samples=samples,
        unsupported=unsupported,
        hot_storage=hot_storage,
        hot_sql=hot,
        mixed_sql=mixed,
        mixed_plan=mixed_plan,
        mixed_match_counts=branch_counts,
        mixed_ranges={"hot": [0, SPLIT], "pin": [SPLIT, SIZE]},
        rule=rule,
        raw_url_admission=raw_refusal or {"status": "matched"},
        pysigma_ch_timed_column="url_folded",
        pysigma_generated=raw,
        pysigma_scoped=statements,
        settings=options,
    )
    return evidence
