"""Check the hand-labelled examples independently of any query engine."""
from collections import defaultdict
from pathlib import Path
import re

import yaml

from models import DetectionCase, Finding, HuntCase, TriageCase

WORKLOADS = Path(__file__).resolve().parents[1] / "workloads"


def event_count(case: DetectionCase) -> list[Finding]:
    groups = defaultdict(list)
    for event in case.events:
        ts = event.ts_unix_ms
        if event.tenant != case.tenant or event.E.lower() != "attack":
            continue
        if case.range_start_unix_ms <= ts < case.range_end_exclusive_unix_ms:
            bucket = ts - (ts - case.bucket_origin_unix_ms) % 10_000
            groups[event.User, bucket].append((ts, event.event_id))
    return [
        Finding(User=user, bucket_start_unix_ms=bucket, count=len(matches),
                ordered_event_ids=[identifier for _, identifier in sorted(matches)])
        for (user, bucket), matches in sorted(groups.items()) if len(matches) >= 2
    ]


def ioc_search(case: HuntCase) -> list[tuple[str, str, str]]:
    start, end = case.range_ms
    matches = []
    for indicator, pattern in case.indicators.items():
        expr = re.escape(pattern).replace(r"\*", ".*").replace(r"\?", ".")
        glob = re.compile(expr, flags=re.ASCII | re.IGNORECASE | re.DOTALL)
        for event in case.events:
            if event.site == case.site and start <= event.ts_ms < end:
                for view in case.views:
                    value = getattr(event, view)
                    if value is not None and glob.fullmatch(value):
                        matches.append((event.id, indicator, view))
    return sorted(matches)


def triage(case: TriageCase) -> list[list[tuple[int, str, str]]]:
    alert, radius = case.alert_ms, case.window_ms
    rows = sorted((e.ts_ms, e.id, e.kind) for e in case.events
                  if e.site == case.site and e.host == case.host
                  and alert - radius <= e.ts_ms < alert + radius)
    size = case.page_size
    return [rows[start:start + size] for start in range(0, len(rows), size)]


def verify(root: Path = WORKLOADS) -> None:
    folder = root / "event-count"
    case = DetectionCase.model_validate_json((folder / "case.json").read_bytes())
    selection, rule = yaml.safe_load_all((folder / "rule.yml").read_text())
    verify_sigma(selection, rule, case.rule_id)
    if event_count(case) != case.expected_findings:
        raise ValueError("event-count: expected findings differ from the oracle")
    hunt = HuntCase.model_validate_json((root / "ioc-search/case.json").read_bytes())
    if ioc_search(hunt) != hunt.expected:
        raise ValueError("ioc-search: expected triples differ from the oracle")
    timeline = TriageCase.model_validate_json((root / "triage/case.json").read_bytes())
    if triage(timeline) != timeline.expected_pages:
        raise ValueError("triage: expected pages differ from the oracle")


def verify_sigma(selection: dict, rule: dict, rule_id: str) -> None:
    contract = {
        "type": "event_count", "rules": [selection["name"]], "group-by": ["User"],
        "timespan": "10s", "window": "tumbling", "condition": {"gte": 2},
    }
    if (selection["detection"] != {"selection": {"E": "attack"}, "condition": "selection"}
            or rule["id"] != rule_id or rule["correlation"] != contract):
        raise ValueError("The reference Sigma rule differs from the event-count oracle")
