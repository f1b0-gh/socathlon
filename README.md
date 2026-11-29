# SOCathlon

Benchmarks for detection, hunting and triage. SOCathlon compares the time it takes to answer the same analyst question on different query engines and checks the answers against a common reference.

| Workload | Analyst question | Result to verify |
|---|---|---|
| Sigma detection | Which users triggered the rule in this window? | Every finding, its aggregate and its ordered event evidence. |
| Retrospective IOC search | Which indicators appeared in this site's telemetry during the interval? | All matching event, indicator and view triples. |
| Alert triage | What happened on this host in the 15 minutes before and after the alert? | A site-scoped timeline with stable ordering. Measure first-page and complete delivery separately. |

## First workload

Start with the [event-count rule](workloads/event-count/rule.yml) and its [reference fixture](workloads/event-count/case.json). The fixture gives the input events and the expected findings at a bucket boundary, including a timestamp tie and a second tenant. The first engine comparison will use Antalya hot, direct Iceberg and pySigma ES|QL. The [detection protocol](docs/detection.md) defines both timing boundaries and records the existing RSigma results.

For IOC search, the starting point is the pg_wildcard corpus of one million documents and 1,000 patterns. Record PostgreSQL on local tables and PostgreSQL accessing Antalya through its foreign data wrapper as distinct routes. [pg_wildcard benchmark protocol](https://github.com/f1b0-gh/pg_wildcard/blob/c172085ba2cc7cdf3e463e557836934462ac5a8e/tests/benchmarks/README.md#current-requalification)
