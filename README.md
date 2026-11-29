# SOCathlon

Benchmarks for detection, hunting and triage. SOCathlon compares the time it takes to answer the same analyst question on different query engines and checks the answers against a common reference.

| Workload | Analyst question | Result to verify |
|---|---|---|
| Sigma detection | Which users triggered the rule in this window? | Every finding, its aggregate and its ordered event evidence. |
| Retrospective IOC search | Which indicators appeared in this site's telemetry during the interval? | All matching event, indicator and view triples. |
| Alert triage | What happened on this host in the 15 minutes before and after the alert? | A site-scoped timeline with stable ordering. Measure first-page and complete delivery separately. |

The hosted substring comparison measures a broad count, a selective URL search and a scoped regex hunt on the same events as Lucene. [Results and method](docs/search-comparison.md)

## Getting started

Run the offline controls and inspect the first runnable comparison with uv. The project pins Python 3.13.13 and its validation dependencies.

```sh
uv run --locked python -m unittest discover -s tests -v
uv run --locked python scripts/bench.py plan --profile smoke
```

The aggregate benchmark compares generated queries on Antalya hot, direct Iceberg and Elasticsearch. The [runbook](docs/running.md) covers local preparation, timed runs and manual GitHub Actions runs. A [private runtime package](docs/packaging.md) lets CI run without access to upstream repositories. The [methodology](docs/methodology.md) defines the clocks, workloads and criteria for publishing a comparison.

The [detection protocol](docs/detection.md) records earlier RSigma measurements and the full-finding contract. The [reference cases](workloads/) cover detection with ordered evidence, IOC search and a paginated triage timeline.
