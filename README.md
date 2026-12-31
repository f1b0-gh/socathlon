# SOCathlon

Two security tools can report the same number of alerts while pointing an analyst to different events. SOCathlon checks what each query returns and measures how long the answer takes. Today it compares generated counts and selected searches on RSigma Antalya (ClickHouse) and Elasticsearch. Complete alerts with their supporting events are still a Python reference case.

In the [detection example](workloads/event-count/case.json), Alice has matching events at 9.999, 10.000 and 10.001 seconds. The [rule](workloads/event-count/rule.yml) requires two in the same fixed ten-second interval. Only the last two count together. A tool that returns two events starting with the first one gets the count right and the evidence wrong.

## What has been measured

| Workload | Status | What the check covers |
|---|---|---|
| [Sigma detection aggregates](docs/detection.md) | Measured | A substring count or every time bucket, group and aggregate. Exact counts and distinct estimates have separate checks. |
| [URL search and regex hunt](docs/search-comparison.md) | Measured | All 144 ordered URL occurrences on one million rows, or nine distinct event and message pairs on 13,009 rows. |
| [Iceberg file pruning](docs/iceberg-guard.md) | Measured | The same ordered matches with and without a file index, including searches that hit all eight files. |
| [Complete Sigma findings](workloads/event-count/) | Fixture only | Python checks two findings and their ordered evidence on nine events. No cross-engine timing includes that evidence. |
| [Retrospective indicator of compromise (IOC) search](workloads/ioc-search/) | Fixture only | Python checks every event, indicator and field match across five events. The timed URL search uses one literal. |
| [Alert triage](workloads/triage/) | Fixture only | Python checks two ordered pages of one host’s timeline across seven events. |

The campaigns use synthetic data, sequential requests and potentially warm caches. The hosted search ranges span two session medians on GitHub runners. Match distribution matters. The file index skipped five files for `attack` and none for `beacon`. Use the [saved samples](docs/evidence.md) to compare routes within a campaign. These measurements cannot establish a general engine ranking or predict concurrent analyst latency.

**Project relationship.** [SOCathlon](https://github.com/f1b0-gh/socathlon) and [RSigma Antalya](https://github.com/f1b0-gh/rsigma-antalya) share the same GitHub owner, `f1b0-gh`. SOCathlon uses RSigma’s converter, service setup and aggregate harness.

## Getting started

From the repository root, use [uv](https://docs.astral.sh/uv/) to check the fixtures and saved measurements, then inspect the aggregate plan. The first run may download Python 3.13.13 and the locked dependencies.

```sh
uv run --locked python -m unittest discover -s tests -v
uv run --locked python scripts/bench.py plan --profile smoke
```

The checks include Alice’s ordered evidence, `e02` then `e03`. The plan describes an `rsigma-aggregate` run with 8,192 rows, one warmup and one sample. Neither command starts a database or measures engine speed.

[Architecture](ARCHITECTURE.md) traces a response from the query to the saved report. The [methodology](docs/methodology.md) defines the clocks and admission checks. The [runbook](docs/running.md) covers local preparation, timed runs and manual GitHub Actions runs. A [private runtime package](docs/packaging.md) lets CI run without access to upstream repositories.

## License

[Apache License 2.0](LICENSE)
