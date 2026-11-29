"""49-hour scoped hunt over a resident index and a pinned event-time archive."""

import hashlib
import json
import re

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
    import pyarrow as pa
    import pyarrow.parquet as pq
    from iceberg_access import upload
    from iceberg_layout import bind_fixture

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

    schema = pa.schema(
        [
            pa.field(
                k,
                pa.int64() if k in ("id", "event_us") else pa.string(),
                nullable=False,
                metadata={"PARQUET:field_id": str(i)},
            )
            for i, k in enumerate(archive[0], 1)
        ]
    )
    uris = []
    for i, (start, stop) in enumerate(
        zip((0, 5760, 11520, 11760), (5760, 11520, 11760, 12000), strict=True)
    ):
        path = out / f"regex-{i}.parquet"
        pq.write_table(
            pa.Table.from_pylist(archive[start:stop], schema),
            path,
            row_group_size=64,
            compression="zstd",
        )
        uri = "s3://warehouse/staging/" + path.name
        upload(ice, path, uri)
        uris.append(uri)
    ice.import_files(uris, "regex_archive")
    doc = ice.observe("namespaces/logs/tables/regex_archive")
    pin = bind_fixture(client, doc, "regex_lake", "regex_collection")
    verify(
        sorted(
            client.rows("SELECT _path,count() FROM regex_lake GROUP BY _path", pin)[0]
        ),
        sorted([u, n] for u, n in zip(uris, [5760, 5760, 240, 240], strict=True)),
    )
    ddl = (
        "CREATE TABLE regex_hot (id Int64,event_us Int64,msg String,tenant String,producer String,host_group String,seq Int64,"
        "INDEX msg_ngrams msg TYPE text(tokenizer='ngrams') GRANULARITY 1) ENGINE=MergeTree "
        "PARTITION BY intDiv(event_us,86400000000) ORDER BY (tenant,producer,host_group,event_us,id) SETTINGS index_granularity=64"
    )
    client.raw(ddl)
    client.raw(
        "INSERT INTO regex_hot FORMAT JSONEachRow",
        body=("\n".join(json.dumps(r) for r in hot) + "\n").encode(),
    )
    mapping = {
        k: {"type": "keyword"}
        for k in ("tier", "msg", "host_group", "tenant", "producer")
    }
    mapping.update({k: {"type": "long"} for k in ("seq", "event_us", "id")})
    verify(
        load_index(
            services,
            "regex-bench",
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
            {"regexp": {"msg": {"value": ".*[0-9]+/v[12]/[0-9]+.*", "flags": "NONE"}}},
        ]
    )
    es_body = {
        "size": 1000,
        "track_total_hits": True,
        "query": {"bool": {"filter": filters}},
        "_source": ["tier", "id", "msg"],
        "sort": ["id", "msg"],
    }

    def elastic(raw_output=False):
        hits = [h["_source"] for h in search_hits(services, "regex-bench", es_body)]
        if raw_output:
            return sorted((r["tier"], r["id"], r["msg"]) for r in hits)
        return Outcome(sorted({(r["id"], r["msg"]) for r in hits}))

    options = dict(pin, use_skip_indexes=1)

    def union(guard):
        suffix = f" AND {GRAMS}" if guard else ""
        return (
            f"SELECT 'hot' AS tier,id,msg FROM regex_hot WHERE {SCOPE} AND seq<=20 AND {EXACT}{suffix} "
            f"UNION ALL SELECT 'lake' AS tier,id,msg FROM regex_lake WHERE {SCOPE} AND {EXACT}"
        )

    def native(guard):
        rows, stats = client.rows(
            f"SELECT DISTINCT id,msg FROM ({union(guard)}) ORDER BY id,msg", options
        )
        return Outcome(list(map(tuple, rows)), stats["query_id"])

    verify(elastic(raw_output=True), raw)
    for guard in (False, True):
        rows, _ = client.rows(
            f"SELECT tier,id,msg FROM ({union(guard)}) ORDER BY tier,id,msg", options
        )
        verify(list(map(tuple, rows)), raw)
    plans = {
        str(g): client.raw("EXPLAIN indexes=1 " + union(g), options)[0]
        for g in (False, True)
    }
    samples = measure(
        {
            "exact": lambda: native(False),
            "guard": lambda: native(True),
            "lucene": elastic,
        },
        expected,
        args.session,
    )
    add_counters(client, samples)
    for s in samples:
        if s["route"] != "lucene" and (s["files"] <= 0 or s["groups"] <= 0):
            raise ValueError("Missing archive read")
    return {
        "samples": samples,
        "expected": expected,
        "raw": raw,
        "source_hash": hashlib.sha256(
            json.dumps(sources, sort_keys=True).encode()
        ).hexdigest(),
        "bounds": [ORIGIN, END],
        "snapshot": doc["metadata"]["current-snapshot-id"],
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
