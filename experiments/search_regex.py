"""49-hour scoped hunt over a resident index and a pinned event-time archive."""

import hashlib
import json
import re
import subprocess
from functools import partial

from search_campaign import (
    Outcome,
    add_counters,
    load_index,
    measure,
    search_hits,
    verify,
)

ORIGIN = 1_767_225_600_000_000
MINUTE = 60_000_000
DAY = 1440 * MINUTE
END = ORIGIN + 2 * DAY + 60 * MINUTE
REGEX = r"\d+/v[12]/\d+"
SIGMA_PATTERN = ".*[0-9]+/v[12]/[0-9]+.*"
GRAMS = "(like(msg, '%/v1%') OR like(msg, '%/v2%'))"
EXACT = r"match(msg, '\\d+/v[12]/\\d+')"
SCOPE = f"tenant='a' AND producer='dns' AND host_group='prod' AND event_us>={ORIGIN} AND event_us<{END}"


def event(i, offset, msg):
    return {
        "id": i,
        "event_us": ORIGIN + offset,
        "msg": msg,
        "tenant": "a",
        "producer": "dns",
        "host_group": "prod",
    }


def corpus():
    archive = []
    for day in range(3):
        for minute in range(120 if day == 2 else 1440):
            for sub in range(4):
                msg = "common item" if sub < 3 else "normal"
                if minute in (4, 6, 1437) and sub == 1:
                    msg = "needle 42/v2/19"
                if minute % 20 == 0 and sub == 0:
                    msg = "miss 8/v3/99"
                row = event(
                    day * 5760 + minute * 4 + sub,
                    day * DAY + minute * MINUTE + sub,
                    msg,
                )
                if sub == 3 and minute % 3 == 0:
                    row[("tenant", "producer", "host_group")[(minute // 3) % 3]] = (
                        "excluded"
                    )
                archive.append(row)
    hot = [
        archive[5760 + 25],
        event(50000, DAY + 6 * MINUTE, "needle 11/v1/54 late"),
        event(50001, DAY + 10 * MINUTE, "needle"),
        event(50002, DAY + 5 * MINUTE, "common"),
        event(50003, DAY + 5 * MINUTE, "after hot watermark needle 1/v1/1"),
        *archive[::12],
        event(61000, DAY + 6 * MINUTE, "/v2/17"),
        event(61001, DAY - 2 * MINUTE, "no /v1 here"),
        event(61002, END - ORIGIN, "endpoint 1/v2/1"),
        dict(event(61003, DAY, "scope 1/v1/1"), tenant="other"),
    ]
    return archive, [dict(r, seq=21 if i == 4 else 20) for i, r in enumerate(hot)]


def regex(args, services, client, ice, out):
    return _regex(args, services, client, ice, out, matrix=False)


def regex_matrix(args, services, client, ice, out):
    return _regex(args, services, client, ice, out, matrix=True)


def bind_regex_files(
    client, ice, out, archive, stops, prefix, table, binding, collection
):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from iceberg_access import upload
    from iceberg_layout import bind_fixture

    schema = pa.schema(
        [
            pa.field(
                k,
                pa.int64() if k in ("id", "event_us", "seq") else pa.string(),
                nullable=False,
                metadata={"PARQUET:field_id": str(i)},
            )
            for i, k in enumerate(archive[0], 1)
        ]
    )
    uris = []
    counts = []
    for i, (start, stop) in enumerate(zip([0, *stops[:-1]], stops, strict=True)):
        counts.append(stop - start)
        path = out / f"{prefix}-{i}.parquet"
        pq.write_table(
            pa.Table.from_pylist(archive[start:stop], schema),
            path,
            row_group_size=64,
            compression="zstd",
        )
        uri = "s3://warehouse/staging/" + path.name
        upload(ice, path, uri)
        uris.append(uri)
    ice.import_files(uris, table)
    doc = ice.observe("namespaces/logs/tables/" + table)
    pin = bind_fixture(client, doc, binding, collection)
    verify(
        sorted(
            client.rows(f"SELECT _path,count() FROM {binding} GROUP BY _path", pin)[0]
        ),
        sorted([u, n] for u, n in zip(uris, counts, strict=True)),
    )
    return doc["metadata"]["current-snapshot-id"], pin


def load_hot(client, table, rows, *, logical_tier):
    tier = "tier String," if logical_tier else ""
    ddl = (
        f"CREATE TABLE {table} (id Int64,event_us Int64,msg String,tenant String,producer String,host_group String,seq Int64,{tier}"
        "INDEX msg_ngrams msg TYPE text(tokenizer='ngrams') GRANULARITY 1) ENGINE=MergeTree "
        "PARTITION BY intDiv(event_us,86400000000) ORDER BY (tenant,producer,host_group,event_us,id) SETTINGS index_granularity=64"
    )
    client.raw(ddl)
    client.raw(
        f"INSERT INTO {table} FORMAT JSONEachRow",
        body=("\n".join(json.dumps(r) for r in rows) + "\n").encode(),
    )
    return ddl


def union(guard, predicate=EXACT):
    suffix = f" AND {GRAMS}" if guard else ""
    return (
        f"SELECT 'hot' AS tier,id,msg FROM regex_hot WHERE {SCOPE} AND seq<=20 AND {predicate}{suffix} "
        f"UNION ALL SELECT 'lake' AS tier,id,msg FROM regex_lake WHERE {SCOPE} AND {predicate}"
    )


def _regex(args, services, client, ice, out, *, matrix):
    archive, hot = corpus()
    sources = [dict(r, tier="lake", seq=0) for r in archive] + [
        dict(r, tier="hot") for r in hot
    ]
    eligible = [
        r
        for r in sources
        if (r["tenant"], r["producer"], r["host_group"]) == ("a", "dns", "prod")
        and ORIGIN <= r["event_us"] < END
        and r["seq"] <= 20
    ]
    raw = sorted(
        (r["tier"], r["id"], r["msg"])
        for r in eligible
        if re.search(REGEX, r["msg"], re.ASCII)
    )
    expected = sorted({(i, msg) for _, i, msg in raw})
    verify((len(raw), len(expected)), (10, 9))
    if not any(
        ("/v1" in r["msg"] or "/v2" in r["msg"])
        and not re.search(REGEX, r["msg"], re.ASCII)
        for r in eligible
    ):
        raise ValueError("Missing gram false positive")

    stops = (5760, 11520, 11760, len(archive))
    snapshot, pin = bind_regex_files(
        client,
        ice,
        out,
        archive,
        stops,
        "regex",
        "regex_archive",
        "regex_lake",
        "regex_collection",
    )
    ddl = load_hot(client, "regex_hot", hot, logical_tier=False)
    index = "rsigma-bench" if matrix else "regex-bench"
    mapping = {
        k: {"type": "keyword"}
        for k in ("tier", "msg", "host_group", "tenant", "producer")
    }
    mapping.update({k: {"type": "long"} for k in ("seq", "event_us", "id")})
    verify(
        load_index(
            services,
            index,
            mapping,
            (sources[i : i + 2000] for i in range(0, len(sources), 2000)),
        ),
        len(sources),
    )
    filters = [
        {"term": {k: v}}
        for k, v in (("tenant", "a"), ("producer", "dns"), ("host_group", "prod"))
    ]
    filters.extend(
        [
            {"range": {"event_us": {"gte": ORIGIN, "lt": END}}},
            {"range": {"seq": {"lte": 20}}},
            {"regexp": {"msg": {"value": SIGMA_PATTERN, "flags": "NONE"}}},
        ]
    )
    es_body = {
        "size": 1000,
        "track_total_hits": True,
        "query": {"bool": {"filter": filters}},
        "_source": ["tier", "id", "msg"],
        "sort": ["id", "msg"],
    }

    def elastic(raw_output=False, *, body=es_body):
        hits = [h["_source"] for h in search_hits(services, index, body)]
        if raw_output:
            return sorted((r["tier"], r["id"], r["msg"]) for r in hits)
        return Outcome(sorted({(r["id"], r["msg"]) for r in hits}))

    options = dict(pin, use_skip_indexes=1)

    sql = {"exact": (union(False), options), "guard": (union(True), options)}
    tiers = {"exact": "mixed", "guard": "mixed"}
    operations = {"lucene": elastic}
    extras = {}
    if matrix:
        snapshot_all, lake_settings, full_ddl = matrix_sources(
            client, ice, out, sources, stops, options
        )
        more_sql, more_tiers, more_operations, extras = matrix_routes(
            args.converter,
            services,
            client,
            options,
            lake_settings,
            es_body,
            elastic,
            raw,
        )
        extras.update(
            full_snapshot=snapshot_all, full_hot_ddl=full_ddl, elastic_mapping=mapping
        )
        sql.update(more_sql)
        tiers.update(more_tiers)
        operations.update(more_operations)

    verify(elastic(raw_output=True), raw)
    for query, settings in sql.values():
        verify(sql_rows(client, query, settings, raw_output=True), raw)
    plans = {
        str(g): client.raw("EXPLAIN indexes=1 " + union(g), options)[0]
        for g in (False, True)
    }
    # Keep the original order used to balance the three-route campaign.
    routes = {
        name: partial(sql_rows, client, query, settings)
        for name, (query, settings) in sql.items()
    }
    routes.update(operations)
    samples = measure(routes, expected, args.session)
    add_counters(client, samples)
    for s in samples:
        if matrix and s["route"] in tiers:
            check_access(tiers[s["route"]], s)
        if (
            not matrix
            and s["route"] != "lucene"
            and (s["files"] <= 0 or s["groups"] <= 0)
        ):
            raise ValueError("Missing archive read")
    if matrix:
        extras["access"] = tiers
        extras["sql"] = {
            name: {
                "source": query,
                "settings": settings,
                "plan": client.raw("EXPLAIN indexes=1 " + query, settings)[0],
            }
            for name, (query, settings) in sql.items()
        }
    return {
        **extras,
        "samples": samples,
        "expected": expected,
        "raw": raw,
        "source_hash": hashlib.sha256(
            json.dumps(sources, sort_keys=True).encode()
        ).hexdigest(),
        "bounds": [ORIGIN, END],
        "snapshot": snapshot,
        "hot_rows": len(hot),
        "lake_rows": len(archive),
        "gram_candidates": sum(
            "/v1" in r["msg"] or "/v2" in r["msg"] for r in eligible
        ),
        "ddl": ddl,
        "exact": union(False),
        "guard": union(True),
        "elastic_body": es_body,
        "plans": plans,
    }


def check_access(tier, counters):
    actual = (
        counters["marks"] > 0,
        counters["files"] > 0,
        counters["groups"] > 0,
        counters["read_rows"] > 0,
    )
    verify(actual, (tier != "pin", tier != "hot", tier != "hot", True))


def sql_rows(client, source, settings, raw_output=False):
    columns = "tier,id,msg" if raw_output else "DISTINCT id,msg"
    order = "tier,id,msg" if raw_output else "id,msg"
    rows, stats = client.rows(
        f"SELECT {columns} FROM ({source}) ORDER BY {order}", settings
    )
    values = list(map(tuple, rows))
    return values if raw_output else Outcome(values, stats["query_id"])


def sigma_rule(pattern):
    return (
        "title: Versioned path with digit components\nlogsource: {category: test}\n"
        f"detection:\n  selected:\n    msg|re: '{pattern}'\n  condition: selected\n"
    )


def rsigma_regex(converter, rule):
    pipeline = (
        "name: identity predicate\ntransformations:\n"
        "  - type: set_state\n    key: query_expression_template\n    val: '{query}'\n"
    )
    request = {
        "rules": rule,
        "pipelines": [pipeline],
        "scalar_schema": {"msg": "String"},
        "options": {},
        "format": "default",
        "warmups": 0,
        "repeats": 1,
    }
    result = json.loads(
        subprocess.check_output(
            [converter], input=json.dumps(request).encode(), timeout=60
        )
    )
    (group,) = result["queries"]
    verify(result["optimized"], True)
    verify(group["warnings"], [])
    (predicate,) = group["sql"]
    return {
        "request": request,
        "predicate": predicate,
        "settings": dict(result["settings"]),
    }


def esql_rows(services, body, raw_output=False):
    reply = services.es_request("POST", "/_query", body)
    verify(reply.get("is_partial", False), False)
    verify([c["name"] for c in reply["columns"]], ["tier", "id", "msg"])
    rows = sorted(map(tuple, reply["values"]))
    return rows if raw_output else Outcome(sorted({(i, msg) for _, i, msg in rows}))


def matrix_sources(client, ice, out, sources, stops, options):
    verify(len(sources), 13_009)
    for row in sources:
        msg = row["msg"]
        verify("\n" in msg or "\r" in msg, False)
        verify(
            bool(re.fullmatch(SIGMA_PATTERN, msg)),
            bool(re.search(REGEX, msg, re.ASCII)),
        )
    # Preserve the four event-time archive files plus one file of resident rows,
    # including the overlapping occurrence and the sequence above the hot fence.
    snapshot, lake_settings = bind_regex_files(
        client,
        ice,
        out,
        sources,
        (*stops, len(sources)),
        "full-regex",
        "regex_all_archive",
        "regex_all_lake",
        "regex_all_collection",
    )
    hot_settings = {"use_skip_indexes": 1}
    lake_settings = dict(lake_settings, **hot_settings)
    # The pinned pySigma ClickHouse backend generates SELECT * FROM events.
    full_ddl = load_hot(client, "events", sources, logical_tier=True)
    columns = list(sources[0])
    all_rows = sorted([r[k] for k in columns] for r in sources)
    for table, settings in (
        ("events", hot_settings),
        ("regex_all_lake", lake_settings),
    ):
        rows, _ = client.rows(f"SELECT {','.join(columns)} FROM {table}", settings)
        verify(sorted(rows), all_rows)
    for table, settings in (
        ("regex_hot", {}),
        ("regex_lake", options),
        ("events", hot_settings),
        ("regex_all_lake", lake_settings),
    ):
        fields = client.rows("DESCRIBE TABLE " + table, settings)[0]
        verify(dict(f[:2] for f in fields)["msg"], "String")

    return snapshot, lake_settings, full_ddl


def matrix_routes(
    converter, services, client, options, lake_settings, es_body, elastic, raw
):
    from conversion import python_conversion
    from sigma.exceptions import SigmaFeatureNotSupportedByBackendError

    hot_settings = {"use_skip_indexes": 1}

    def single(source, predicate):
        return f"SELECT tier,id,msg FROM {source} WHERE {SCOPE} AND seq<=20 AND {predicate}"

    sql = {
        "hot": (single("events", EXACT), hot_settings),
        "pin": (single("regex_all_lake", EXACT), lake_settings),
    }
    tiers = {"hot": "hot", "pin": "pin"}
    operations = {}
    evidence = {}
    unsupported = {}
    scope_filters = es_body["query"]["bool"]["filter"][:-1]
    for label, pattern in (("original", REGEX), ("portable", SIGMA_PATTERN)):
        rule = sigma_rule(pattern)
        rsigma = rsigma_regex(converter, rule)
        predicate = rsigma["predicate"]
        candidates = {
            "rsigma_hot": (single("events", predicate), hot_settings),
            "rsigma_pin": (single("regex_all_lake", predicate), lake_settings),
            "rsigma_mixed": (union(False, predicate), options),
        }
        candidates = {
            name: (query, dict(settings, **rsigma["settings"]))
            for name, (query, settings) in candidates.items()
        }
        runners = {
            name: partial(sql_rows, client, query, settings)
            for name, (query, settings) in candidates.items()
        }
        record = {"rule": rule, "rsigma": rsigma, "pysigma": {}, "controls": {}}
        evidence[label] = record
        for name in ("pysigma_ch", "pysigma_esql", "pysigma_lucene"):
            try:
                (query,) = python_conversion(name, rule)
            except (
                SigmaFeatureNotSupportedByBackendError,
                NotImplementedError,
            ) as error:
                refusal = {"status": "conversion_refused", "reason": str(error)}
                record["controls"][name] = refusal
                if label == "portable":
                    unsupported[name] = refusal
                continue
            if name == "pysigma_ch":
                source = f"SELECT tier,id,msg FROM ({query}) WHERE {SCOPE} AND seq<=20"
                candidates[name] = source, hot_settings
                runners[name] = partial(sql_rows, client, source, hot_settings)
                request = source
            elif name == "pysigma_esql":
                request = {
                    "query": query + " | KEEP tier,id,msg | LIMIT 10000",
                    "filter": {"bool": {"filter": scope_filters}},
                }
                runners[name] = partial(esql_rows, services, request)
            else:
                combined = {"bool": {"filter": [*scope_filters, query["query"]]}}
                request = dict(es_body, query=combined)
                runners[name] = partial(elastic, body=request)
            record["pysigma"][name] = {"generated": query, "scoped_request": request}
        for name, run in runners.items():
            actual = run(raw_output=True)
            status = "matched" if actual == raw else "semantic_mismatch"
            record["controls"][name] = {"status": status, "occurrences": actual}
            if label == "original":
                continue
            if actual != raw:
                unsupported[name] = {
                    "status": status,
                    "reason": "Generated regex failed the scoped occurrence oracle.",
                    "actual": actual,
                    "expected": raw,
                }
            elif name in candidates:
                sql[name] = candidates[name]
                tiers[name] = (
                    "hot" if name == "pysigma_ch" else name.removeprefix("rsigma_")
                )
            else:
                operations[name] = run
    return (
        sql,
        tiers,
        operations,
        {
            "sigma": evidence,
            "unsupported": unsupported,
        },
    )
