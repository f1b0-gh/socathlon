# SOCathlon methodology

A result answers one analyst question on one immutable corpus. Compare routes only when they return the same answer under the same clock, scope and resource budget. Publish one row per contract, route, dataset and session. There is no combined score.

The [substring and regex comparison](search-comparison.md) and [direct Iceberg file-guard benchmark](iceberg-guard.md) document search-specific fixtures, clocks and admission checks. The [archive](evidence.md) lists which measurements can be checked offline. RSigma supplies the aggregate harness and converters under the same GitHub owner as SOCathlon. An independent expected answer checks semantics. It does not establish independent replication.

## Workloads and admission

| Workload | Unit of work and expected answer | Admission control | Current execution |
|---|---|---|---|
| Detection, aggregate | One generated query. For detection return the count; for correlation return every bucket, group and aggregate. Exact and approximate distinct have separate contracts. | The upstream eight-event control checks identities and bucket/group results, and a separate scaled oracle checks every warmup and sample. A converter refusal names the unsupported contract. | Pinned RSigma harness on hot MergeTree, direct Iceberg, Iceberg catalogue and supported pySigma routes. |
| Detection, complete finding | One exact event-count rule for one tenant. Return rule, group, UTC bucket start, count and all ordered contributing events. | Two findings across a bucket edge, equal timestamps with distinct IDs, tenant isolation and an exclusive range end. Enforce occurrence identity, pagination and truncation controls before timing. | Reference fixture. Cross-engine evidence adapters still need qualification. [Detection protocol](detection.md) |
| Retrospective IOC search | For a site in a half-open interval, return the complete multiset of event, indicator and view triples. A hit in two fields counts twice. | The control uses case-insensitive ASCII whole-field globs, overlapping indicators, a null field, another site and an upper-bound event. Compare sorted triples with multiplicity. | Reference fixture. Target routes are local PostgreSQL with pg_wildcard, PostgreSQL FDW to Antalya, native Antalya and Elasticsearch wildcard fields. |
| Alert triage | Return a site's host timeline within 15 minutes either side of an alert. Project timestamp, event ID and kind. Order by timestamp then event ID. | A timestamp tie crosses a two-row page. Check both pages, the included lower and excluded upper endpoints, host and site. A cursor must retain all rows from the same immutable view. | Reference fixture. Hot store and direct Iceberg replay can enter once readers return complete pages. |

The three hand-labelled [fixtures](../workloads/) are Python controls. The executable aggregate baseline uses its own pinned generator. The [matrix distinct check](search-comparison.md#approximate-distinct-accuracy) separates regression against pinned engine estimates from error against the fixture’s exact cardinality.

The measured URL search checks one literal. A complete IOC sweep must also preserve overlapping indicators and matches in multiple fields. The separate [pg_wildcard study](https://github.com/f1b0-gh/pg_wildcard/blob/c172085ba2cc7cdf3e463e557836934462ac5a8e/tests/benchmarks/README.md#current-requalification) used one million documents and 1,000 patterns. Its timings do not cover SOCathlon’s site and time filters. For a scaled comparison, freeze the generator revision, seed, distinct values per field and expected triples after applying those filters. Publish both shared- and unrelated-literal variants.

## Inputs and physical preparation

1. Freeze the rule or indicator revision, tenant/site, time zone, half-open interval and output fields. Identify the dataset by generator revision, parameters and canonical content digest. Keep event identifiers stable across loads. Declare normalization, case folding, wildcard escaping and missing/null treatment for each new corpus.
2. Load identical logical rows into each route. Record row count, distinct IDs, bounds, canonical hashes and an independent expected answer. Check duplicate, missing and extra rows. Preserve ordered evidence and pagination boundaries where they are observable.
3. Record build IDs, generated queries, schema, mappings, sort/partition keys, shard count, indexes, query settings, CPU limits/affinity, memory, engine threads, storage and network placement. For Iceberg include snapshot, files, row groups, compression, catalogue calls and object-store requests. For PostgreSQL FDW include both servers and the location of any local recheck.
4. Account separately for compilation, load, index build/merge, refresh, snapshot creation/protection, bytes stored and preparation time. Pin the immutable source for the whole comparison. A failed refresh, partial search or unverified snapshot invalidates admission.
5. Keep one independent correctness oracle per workload. Agreement between two engines alone cannot detect a shared translation error. First qualify on small controls, including empty results, threshold edges and pagination. Validate every measured result outside the timer. A successful empty response is only valid when the oracle expects it.

## Clocks and sample design

| Clock | Start | Stop |
|---|---|---|
| Generated query | Dispatch the first request on an established client | Receive and decode the complete aggregate or count response |
| Complete finding | Begin per-run planning and source authorization on prepared inputs | Confirm completion and assemble the last ordered contribution |
| IOC sweep | Dispatch the first indicator batch | Consume every matching triple, including FDW rechecks or client-side merging |
| Triage, first page / full timeline | Submit the scoped timeline request | Decode the first page / consume and decode the final page of the same timeline |

Record monotonic client wall time as the primary metric. Record backend execution time, CPU, bytes/rows read, network requests, evidence bytes and returned rows where available. A count, first page, server-only execution time, or Elasticsearch `took` has a different contract from complete client-side delivery. Keep findings delivery to a SIEM or PostgreSQL outside the detection clock.

The executable **smoke** profile uses 8,192 rows, one fresh session, one warmup and one sample per admitted route/workload. It exercises provisioning, correctness, instrumentation and teardown. The **campaign** uses one million rows, two independently prepared sessions, two warmups and seven measured repetitions per route/workload in each. The pinned harness rotates the first route within each session and repeats its starting order in the next. For new comparative workloads, counterbalance starting order across sessions as well. Execute routes sequentially on the same host. Record simultaneous background work, throttling and memory pressure.

Declare cache policy before timing. The aggregate profile permits warm OS and metadata caches and disables query/result caches. “Iceberg” identifies a storage tier. A cold-cache study needs its own reset procedure and evidence that it worked. Record first-use/proof issuance separately from reuse. Keep rules, resource limits, preparation and cache settings fixed within a pair.

## Reading and retaining a run

- Keep raw samples, route order, warmup flags, per-session medians and paired differences. Report effect size relative to the named baseline per session. A reversal between sessions is evidence of variability. Repeat on independent hosts or sessions before generalizing. Seven samples make nearest-rank p95 the maximum.
- Record distinct statuses for a valid sample, unsupported contract, conversion failure, correctness mismatch, timeout, resource exhaustion and incomplete run. Keep the reason and raw evidence. Exclude invalid and warmup samples from summaries. A failed cohort retains diagnostics and contributes no comparative ranking.
- Report the cost alongside latency: allocated CPU and RAM per engine and helper service, build/load time, on-disk bytes and object-store traffic. Runners hosted by different providers, different data distributions, or latency endpoints get separate tables. Compute cost per query only with a stated cost model.
- Retain the corpus definition and digests, raw samples, parameters, engine and harness revisions, environment, queries, plans, counters and cleanup receipts. Keep generated payloads and engine state out of Git. The [runbook](running.md) lists artifacts and retention.
- Expand along one dimension per experiment: corpus size, selectivity, skew, time span, indicator overlap, wildcard shape, projected payload, result size or concurrency. Approximate distinct needs error and alert-decision measurements against exact values near the threshold. Report exact replay cost separately. Benchmark concurrent analyst sessions separately from single-query latency.
