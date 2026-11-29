# Detection benchmark protocol

The published measurements below come from RSigma Antalya. SOCathlon’s first comparison targets a complete finding for one exact event-count rule. [Reference rule and fixture](../workloads/event-count/)

The [hosted campaign](https://github.com/f1b0-gh/socathlon/actions/runs/46235492377) repeated the aggregate comparison on one million events. The [results table](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/README.md#performance-comparison) gives the two-session ranges.

<a id="existing-measurements"></a>

## Earlier local measurements

Each cell gives the median query time in milliseconds for **session A / session B**, including HTTP and JSON decoding. Each query engine had two CPUs and 4 GiB of RAM. Iceberg used four Parquet files on local S3, with additional resources for storage and the catalogue. Warm OS and metadata caches were possible. [Timing contract and pinned versions](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/docs/performance.md#matched-hot-iceberg-and-elasticsearch)

| Generated query on one million events | Antalya hot | Antalya direct Iceberg | pySigma ES&#124;QL | pySigma Lucene |
|---|---:|---:|---:|---:|
| Substring, count only | 38.20 / 40.02 | 65.26 / 60.33 | 61.36 / 52.78 | 18.89 / 18.87 |
| Event count by bucket and group | 123.12 / 126.76 | 110.46 / 131.94 | 182.34 / 213.33 | Unsupported |
| Exact distinct by bucket and group | 104.19 / 117.02 | 125.27 / 124.05 | Unsupported | Unsupported |
| Approximate distinct by bucket and group | 114.13 / 111.66 | 124.33 / 124.42 | 186.05 / 187.82 | Unsupported |

## What the results support

**Antalya was faster than Elasticsearch ES|QL for the fixed-window aggregations tested.** Compared within each session, hot used 32–41% less elapsed time for event count and 39–41% less for approximate distinct. Direct Iceberg used 38–39% and 33–34% less, respectively. All 238 measured executions in the comparison matched the independent oracle. Iceberg beat hot for event count in A and trailed it in B. Those close results make direct Iceberg a credible replay option for this highly compressible, four-file snapshot on local S3. The distinct fixture had at most two selected values per group, so accuracy near a high-cardinality alert threshold remains an open question. [Paired timings and fixture limits](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/docs/performance.md#matched-hot-iceberg-and-elasticsearch)

**Text-search latency depends on where the matches fall.** Lucene led at 19 ms when the substring matched half the corpus. Elasticsearch indexed the keyword field and the hot MergeTree had no text index. In a separate 1.5 GiB engine configuration on unique texts, Antalya’s trigram index beat Lucene for a single match (29–35 ms versus 53–57 ms). Lucene led when about 40% matched (143 ms versus 344–358 ms). In a replay of 524,288 Scenar events with one injected `whoami` match, the trigram index read one of 64 granules. With a match every 69 rows it had to read all 64. [Text-index experiments and Scenar replay](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/docs/performance.md#inverted-text-indexes)

**Repeated event-ID validation was a major CPU cost in the Iceberg runner.** On a different million-event fixture, three rules shared the same 31,250 matching events, all at one timestamp. Both plans read the same four Parquet row groups and 2.53 MB from S3. Reusing a snapshot identity proof cut median server CPU from **4.16 s to 0.42 s** and median elapsed time through confirmation, finding decoding and evidence attachment from **4.73 s to 1.11 s**. The proof won all four pairs and preserved all **2,931 findings and 93,750 contributions**. Issuance took another **0.88 s** on an already protected snapshot. The current proof accepts up to one million rows. [Runner measurements](https://github.com/f1b0-gh/rsigma-antalya/pull/60) · [Fixture generator](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/rsigma-antalya-runner/scripts/iceberg_fixture.py#L175) · [Proof eligibility](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/rsigma-antalya-runner/src/source/identity.rs#L87)

These results are consistent with the work each query performed. ClickBench’s combined score weights loading, storage size, cold queries and hot queries. For the SIEM decision, the outstanding comparison is elapsed time to produce the same finding with all its evidence on Elasticsearch and Antalya. Downstream delivery is outside that clock. [ClickBench methodology](https://github.com/ClickHouse/ClickBench#methodology)

## First comparison to run

Use one exact Sigma `event_count` rule on Antalya hot, Antalya direct Iceberg and pySigma ES|QL. Select `E: attack` for one tenant, group by `User`, and emit a finding at two or more events in a 10-second UTC tumbling bucket. Start with compiled rules. Record the generated queries and the digest of one canonical input corpus loaded into all three routes.

**Make bucket errors observable.** For one user, place three selected events at one millisecond before a bucket boundary, exactly on it and one millisecond after it. Only the second bucket should emit, with count two and the latter two event IDs. Add a matching event for another tenant, two events tied on timestamp with distinct IDs, and groups on both sides of the threshold. Carry these cases into the million-row fixture. Derive expected findings directly from the input using half-open buckets and a fixed UTC origin. Compare the logical occurrence key (tenant, rule, group, bucket start), count and ordered contribution list (detection, event ID, timestamp). Check encoded occurrence IDs against fixed reference vectors independently of the runner’s ID helper.

**Build the Elasticsearch evidence path.** The current ES|QL harness returns bucket, group and count and appends `LIMIT 10000`. For the proposed full-finding adapter, refresh and write-block a dedicated concrete index and record its UUID. Run the generated correlation against that index. Page the underlying detection hits once across the requested tenant and time range, using a point-in-time search on the same index, `search_after` and a stable tie-breaker. Attach hits to the qualifying buckets. Include every page and the client-side grouping and encoding in the full timer. Reject partial responses, failed shards, timeouts, truncated aggregates and missing or duplicate evidence. Force several evidence pages in a positive test. In a second test, generate more than 10,000 qualifying groups and require the capped route to refuse the result. [Current harness](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/tests/performance/execution.py#L85) · [Elasticsearch pagination](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results)

| Output to compare | Start | Stop |
|---|---|---|
| Aggregate query | Send the generated query | Decode the entire bucket/group/count response |
| Complete finding | Begin per-run planning and authorization on prepared inputs | Confirm successful completion, decode every finding and attach all ordered evidence |

For the complete-finding clock, include Iceberg proof selection and source checks, and Elasticsearch evidence retrieval, page handling and completion checks. Validate all warmups and measured outputs against the independent oracle outside the timer. Report findings, contributions, evidence bytes and request count beside each latency. A route with incomplete evidence gets a reason in the results and no full-finding timing.

## Reporting and follow-up

- Run paired sessions with balanced execution order and publish the session medians and paired differences. Record engine and backend versions, mappings, indexes, cache settings, resource limits and host load. Charge ingestion, index build, storage size and snapshot protection separately. Report the first run including proof issuance and repeated runs reusing it. Record the Iceberg plan actually selected, especially above the proof’s row limit. Retain raw samples and checksums, then remove generated data. Run locally first and reserve larger campaigns for a dedicated machine. [Existing harness](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/experimental/sql-performance/README.md#matched-hot-iceberg-and-elasticsearch-comparison)
- After exact event count passes, extend to distinct counts and the three-rule bundle. Compare common supported members on every route and publish coverage. The generated ES|QL exact-distinct cell stays unsupported. For approximate distinct, vary the true cardinality around the threshold and into the sketch regime. Report estimate error, missed findings and extra findings against an exact oracle. If exact decisions are required, time exact replay of the entire retained window, including groups the estimate missed. [RSigma cardinality policy](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/docs/optimizations.md#distinct-cardinality-policy) · [ES|QL COUNT_DISTINCT](https://www.elastic.co/docs/reference/query-languages/esql/functions-operators/aggregation-functions/count_distinct)
- Vary match frequency, text uniqueness and window width before growing the corpus. Borrow Rally’s versioned corpus, operations and schedule to make runs reproducible. [Rally tracks](https://esrally.readthedocs.io/en/stable/track.html#definition)
