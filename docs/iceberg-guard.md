# Direct Iceberg wildcard measurement

The file index cut query time when five files could be skipped. For `beacon`, both routes read all eight files. The indexed route was slightly slower in session 1 and slightly faster in session 2 for both fields. The control with no index proof also read all eight files.

## Measured results

Each pair gives the client median in milliseconds for **session 1 / session 2** of [run 46246420986](https://github.com/f1b0-gh/socathlon/actions/runs/46246420986). The comparison is entirely within Antalya. There is no Elasticsearch timing in this run.

| Case | Occurrences | Files read, scan / planner | Scan (ms) | With planner (ms) |
|---|---:|---:|---:|---:|
| Host contains `attack` | 144 | 8 / 3 | 43.96 / 49.42 | 27.79 / 29.60 |
| URL contains `attack` | 144 | 8 / 3 | 51.25 / 47.38 | 29.15 / 30.49 |
| Host contains `beacon` | 256 | 8 / 8 | 53.31 / 53.39 | 53.97 / 53.00 |
| URL contains `beacon` | 256 | 8 / 8 | 56.89 / 55.93 | 57.85 / 55.81 |
| Host contains `attack`, no proof | 144 | 8 / 8 | 48.06 / 47.06 | 48.29 / 49.97 |

The [archived environment](../results/46246420986/environment.json) pins RSigma at `f7b44307`. The current workflow pins a later revision. The [search comparison](search-comparison.md) used different sessions and included Elasticsearch. Keep the two sets of timings separate.

[Session 1 samples](../results/46246420986/session-1/samples-with-counters.json) · [Session 2 samples](../results/46246420986/session-2/samples-with-counters.json) · [Paired differences and counters](../results/46246420986/summary.json) · [Offline verification](evidence.md)

## Method

Start a campaign with `gh workflow run iceberg-guard.yml --repo f1b0-gh/socathlon --ref main`. The workflow builds the pinned public RSigma converter and sidecar utility. The two routes query one immutable direct `IcebergS3` snapshot in each session. Both run the same release-generated Sigma scalar `contains` predicate, site and half-open timestamp filter, projection and ordering. The candidate process adds the guard returned for that field and literal. The underlying predicate uses `lowerUTF8`. The client sends each field and literal to a persistent process for its index and includes that round trip in every candidate timing.

The fixture contains one million deterministic occurrences in eight Parquet files with 8,192-row groups. Host and URL have different mixtures of ASCII, Unicode, empty strings and nulls. For `attack` a mixed file contains `ATTACK` and an intentionally unindexed file contains ASCII matches. Each `beacon` workload has matches in all eight files. A fifth case loads a host without an available sidecar. The verified producer receives the other seven immutable files for each column. Each file is hashed before upload and its object path, row count and field IDs are checked against the Iceberg snapshot.

The independent Python oracle applies Unicode lowercase and literal substring matching to this fixture's alphabet. It applies the site and time boundaries, then retains both the unique occurrence and its repeated event ID. Each warmup and measured response must equal the complete sorted oracle result. A same-count substitution, loss of a repeated event, incorrect ordering, or unexpected match fails the session. Missing or partial physical counters also fail it. The artifact records expected identities, per-response digests and first mismatch rows when applicable.

Two sequential, independently prepared service sessions each run two warmup pairs and seven measured pairs per workload. The first route alternates by pair and flips in the second session. The artifact gives wall time through response transfer and JSON decoding, planning time, paired differences, server time, files, row groups, logical rows/bytes and S3 requests/bytes. Oracle verification, plan inspection, fixture generation, snapshot import, rule compilation, index construction and process startup are outside the sample timer. The preparation records include producer time, sidecar bytes, and first-plan latency. OS, engine metadata and object-store caches can warm. The harness disables query, condition, uncompressed and filesystem caches and caps each query at two threads and 1 GiB. These results measure the authenticated sidecar host and direct SQL access on this fixture. Public runner lifecycle qualification is a separate check.
