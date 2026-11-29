"""Prepare qualified scalar Sigma expressions and snapshot-bound sidecar clients."""

import json
import selectors
import subprocess
import time
from contextlib import contextmanager

from iceberg_guard_fixture import FIELDS, LITERALS, UNKNOWN_PART, save


def compile_rules(converter, pin):
    pipeline = (
        "name: identity predicate\ntransformations:\n"
        "  - type: set_state\n    key: query_expression_template\n    val: '{query}'\n"
    )
    results = {}
    for field in FIELDS:
        for literal in LITERALS:
            rule = (
                f"title: {field} contains {literal}\nlogsource: {{category: test}}\n"
                f"detection:\n  selected: {{{field}|contains: {literal}}}\n  condition: selected\n"
            )
            request = {
                "rules": rule,
                "pipelines": [pipeline],
                "scalar_schema": {field: pin["schema"][field]},
                "options": {},
                "format": "default",
                "warmups": 0,
                "repeats": 1,
            }
            output = subprocess.run(
                [converter],
                input=json.dumps(request),
                text=True,
                stdout=subprocess.PIPE,
                check=True,
                timeout=60,
            )
            result = json.loads(output.stdout)
            (group,) = result["queries"]
            (predicate,) = group["sql"]
            if not result["optimized"] or group["warnings"] or "lowerUTF8(" not in predicate:
                raise ValueError(f"Expected one release-built Unicode substring predicate: {group}")
            results[f"{field}-{literal}"] = {
                "rule": rule,
                "pipeline": pipeline,
                "predicate": predicate,
                "settings": dict(result["settings"]),
                "conversion_ns": result["samples_ns"][0],
            }
    return results


def index_field(binary, data, out, pin, field):
    arguments = [out / (field + suffix) for suffix in (".manifest.json", ".puffin", ".coverage.json")]
    manifest = {k: pin[k] for k in ("table_uuid", "snapshot_id", "sequence_number")}
    manifest.update(
        field_id=pin["field_ids"][field],
        field=field,
        files=[
            {"local": str(data / name), "lake_path": uri}
            for name, uri in sorted(pin["paths"].items())
            if name != f"part-{UNKNOWN_PART}.parquet"
        ],
    )
    save(arguments[0], manifest)
    start = time.perf_counter_ns()
    subprocess.run([binary, "build", *arguments], check=True, timeout=300)
    return arguments, {
        "build_ns": time.perf_counter_ns() - start,
        "index_bytes": arguments[1].stat().st_size,
        "coverage_bytes": arguments[2].stat().st_size,
    }


@contextmanager
def planner(binary, arguments):
    proc = subprocess.Popen(
        [binary, "serve", *arguments], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    try:
        with selectors.DefaultSelector() as reader:
            reader.register(proc.stdout, selectors.EVENT_READ)

            def request(field, literal):
                proc.stdin.write(json.dumps({"field": field, "literal": literal}) + "\n")
                proc.stdin.flush()
                if not reader.select(60):
                    raise TimeoutError("Sidecar planning exceeded one minute")
                line = proc.stdout.readline()
                if not line:
                    raise RuntimeError(f"Sidecar process returned EOF (exit={proc.poll()})")
                response = json.loads(line)
                guard = response["guard"]
                if guard is not None and (not isinstance(guard, str) or not guard.strip()):
                    raise ValueError(f"Invalid sidecar response: {response}")
                return guard

            yield request
        proc.stdin.close()
        if proc.wait(10) != 0:
            raise RuntimeError(f"Sidecar process exited {proc.returncode}")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(10)
        proc.stdin.close()
        proc.stdout.close()
