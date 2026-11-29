"""SOCathlon input contracts and the fields consumed from RSigma evidence."""
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, PositiveInt, model_validator


class Fixture(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")


class DetectionEvent(Fixture):
    event_id: str
    ts_unix_ms: int
    tenant: str
    User: str
    E: str


class Finding(Fixture):
    User: str
    bucket_start_unix_ms: int
    count: PositiveInt
    ordered_event_ids: list[str]


class DetectionCase(Fixture):
    rule_id: str
    tenant: str
    bucket_origin_unix_ms: int
    range_start_unix_ms: int
    range_end_exclusive_unix_ms: int
    events: list[DetectionEvent]
    expected_findings: list[Finding]

    @model_validator(mode="after")
    def check_range(self):
        if self.range_start_unix_ms >= self.range_end_exclusive_unix_ms:
            raise ValueError("Detection interval must have positive duration")
        return self


class HuntEvent(Fixture):
    id: str
    site: str
    ts_ms: int
    host: str | None
    url: str | None


class HuntCase(Fixture):
    site: str
    range_ms: tuple[int, int]
    views: list[Literal["host", "url"]]
    indicators: dict[str, str]
    events: list[HuntEvent]
    expected: list[tuple[str, str, str]]

    @model_validator(mode="after")
    def check_range(self):
        if self.range_ms[0] >= self.range_ms[1]:
            raise ValueError("Hunting interval must have positive duration")
        return self


class TimelineEvent(Fixture):
    id: str
    site: str
    host: str
    ts_ms: int
    kind: str


class TriageCase(Fixture):
    site: str
    host: str
    alert_ms: int
    window_ms: PositiveInt
    page_size: PositiveInt
    events: list[TimelineEvent]
    expected_pages: list[list[tuple[int, str, str]]]


class Evidence(BaseModel):
    # The upstream report also contains queries, counters and storage metadata.
    model_config = ConfigDict(strict=True, extra="ignore")


class Sample(Evidence):
    route: str
    iteration: Annotated[int, Field(ge=0)]
    warmup: bool
    wall_ns: PositiveInt


class WorkloadResult(Evidence):
    queries: dict[str, object]
    executions: list[Sample]


class Session(Evidence):
    complete: bool
    profiles: dict[str, WorkloadResult]


class Layout(Evidence):
    name: str


class EngineReport(Evidence):
    complete: bool
    rows: PositiveInt
    layout: Layout
    sessions: list[Session]
