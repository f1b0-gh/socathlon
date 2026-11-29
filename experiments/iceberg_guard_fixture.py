"""Frozen occurrence corpus and independent Unicode substring oracle."""

import hashlib
import json
from pathlib import Path

FIELDS = ("host", "url")
LITERALS = ("attack", "beacon")
PARTS = 8
UNKNOWN_PART = 7
SCOPE = "site = 'paris' AND ts_ms >= 1000 AND ts_ms < 2000"


def save(path, value):
    path.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def event(part, offset, per_file):
    occurrence = part * per_file + offset
    event_id = occurrence // 2
    site, stamp = "paris", 1500
    host = f"node-{occurrence:07d}.example"
    url = f"https://{host}/login"
    marker = offset % 8192
    if marker in (4, 5, 6, 7, 8, 9):
        if part in (0, 1, UNKNOWN_PART):
            host = "ATTACK.local" if part == 1 else "ATTACK.local"
        if part in (0, 2, UNKNOWN_PART):
            url = "/callback/ATTACK" if part == 2 else "/callback/ATTACK"
        if marker == 6:
            site = "lyon"
        elif marker == 7:
            stamp = 2000
        elif marker == 8:
            stamp = 999
        elif marker == 9:
            stamp = 1000
    elif marker in (11, 12):
        host, url = "Beacon.example", "/path/BEACON"
    elif marker == 13:
        host, url = "", None
    elif marker == 14:
        host, url = None, ""
    return occurrence, event_id, site, stamp, host, url


def hits(rows, field, literal):
    index = {"host": 4, "url": 5}[field]
    return [
        [row[0], row[1]]
        for row in rows
        if row[2] == "paris"
        and 1000 <= row[3] < 2000
        and row[index] is not None
        and literal in row[index].lower()
    ]


def verify_ids(actual, expected):
    if actual != expected:
        from collections import Counter

        wanted = Counter(map(tuple, expected))
        received = Counter(map(tuple, actual))
        raise ValueError(
            f"Occurrence mismatch: missing {list((wanted - received).items())[:12]}, "
            f"extra {list((received - wanted).items())[:12]}, "
            f"expected {len(expected)}, received {len(actual)}"
        )


def prepare_data(directory, count):
    import pyarrow as pa
    import pyarrow.parquet as pq

    if count % PARTS or count // PARTS < 16:
        raise ValueError("Row count must be divisible by eight with at least sixteen rows per file")
    columns = [
        ("occurrence", pa.int64()),
        ("event_id", pa.int64()),
        ("site", pa.string()),
        ("ts_ms", pa.int64()),
        ("host", pa.string()),
        ("url", pa.string()),
    ]
    schema = pa.schema(
        [
            pa.field(name, ty, metadata={"PARQUET:field_id": str(i)})
            for i, (name, ty) in enumerate(columns, 1)
        ]
    )
    directory.mkdir()
    files = {}
    expected = {f"{field}-{literal}": [] for field in FIELDS for literal in LITERALS}
    size = count // PARTS
    for part in range(PARTS):
        rows = [event(part, offset, size) for offset in range(size)]
        for field in FIELDS:
            for literal in LITERALS:
                expected[f"{field}-{literal}"].extend(hits(rows, field, literal))
        table = pa.Table.from_arrays(
            [
                pa.array(values, type=column.type)
                for values, column in zip(zip(*rows), schema, strict=True)
            ],
            schema=schema,
        )
        path = directory / f"part-{part}.parquet"
        pq.write_table(table, path, compression="zstd", row_group_size=8192, write_page_index=True)
        files[path.name] = {"bytes": path.stat().st_size, "sha256": digest(path)}
    return files, expected


def bind(client, ice, data, files, count):
    """Reconcile the immutable manifest, physical _path and trusted input bytes."""
    from iceberg_access import inspect_manifest, upload
    from iceberg_layout import bind_fixture

    uris = {}
    for name, receipt in files.items():
        file = data / name
        if digest(file) != receipt["sha256"]:
            raise ValueError(f"Fixture content changed: {name}")
        uri = f"s3://warehouse/staging/{name}"
        upload(ice, file, uri)
        uris[uri] = count // PARTS
    ice.import_files(list(uris), "guard_events")
    doc = ice.observe("namespaces/logs/tables/guard_events")
    meta = doc["metadata"]
    manifests = [(uri, rows) for status, uri, rows, *_ in inspect_manifest(client, meta) if status != 2]
    if sorted(manifests) != sorted(uris.items()):
        raise ValueError(f"Iceberg manifest differs from imported source files: {manifests}")
    settings = bind_fixture(client, doc, "guard_events", "guard_collection")
    observed, _ = client.rows("SELECT _path, count() FROM guard_events GROUP BY _path", settings)
    if sorted(map(tuple, observed)) != sorted(uris.items()):
        raise ValueError(f"Direct snapshot _path mapping differs from immutable manifest: {observed}")
    fields = next(s["fields"] for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
    field_ids = {field["name"]: field["id"] for field in fields}
    if field_ids != dict(zip(("occurrence", "event_id", "site", "ts_ms", *FIELDS), range(1, 7))):
        raise ValueError(f"Iceberg field IDs differ from physical Parquet field IDs: {field_ids}")
    snapshot = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
    schema = dict(
        client.rows(
            "SELECT name, type FROM system.columns WHERE database = currentDatabase() "
            "AND table = 'guard_events'"
        )[0]
    )
    return {
        "table_uuid": meta["table-uuid"],
        "metadata_location": doc["metadata-location"],
        "snapshot_id": snapshot["snapshot-id"],
        "sequence_number": snapshot["sequence-number"],
        "schema_id": meta["current-schema-id"],
        "settings": settings,
        "schema": schema,
        "field_ids": field_ids,
        "paths": {Path(uri).name: uri for uri in uris},
    }
