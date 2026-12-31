# Detection benchmark protocol

The measurements cover generated count and aggregation queries. The [reference rule and fixture](../workloads/event-count/) also require ordered event IDs. No cross-engine measurement here includes that step.

<a id="existing-measurements"></a>

## Earlier local measurements

RSigma ran this comparison on a shared Ryzen 5 PRO 4650U on 28 November 2026. Each cell gives the median query time in milliseconds for **session A / session B**, including HTTP and JSON decoding. Each query engine had two CPUs and 4 GiB of RAM. Iceberg used four Parquet files on local S3, with additional resources for storage and the catalogue. OS and metadata caches could warm. [Local samples](../results/local-20261128.json) · [Timing contract and pinned versions](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/docs/performance.md#matched-hot-iceberg-and-elasticsearch)

| Generated query on one million events | Antalya hot | Antalya direct Iceberg | pySigma ES&#124;QL | pySigma Lucene |
|---|---:|---:|---:|---:|
| Substring, count only | 38.20 / 40.02 | 65.26 / 60.33 | 61.36 / 52.78 | 18.89 / 18.87 |
| Event count by bucket and group | 123.12 / 126.76 | 110.46 / 131.94 | 182.34 / 213.33 | Unsupported |
| Exact distinct by bucket and group | 104.19 / 117.02 | 125.27 / 124.05 | Unsupported | Unsupported |
| Approximate distinct by bucket and group | 114.13 / 111.66 | 124.33 / 124.42 | 186.05 / 187.82 | Unsupported |

## Why the substring times differ

The figures below come from separate campaigns. Each pair is the median in milliseconds for session A / B. All three rows use the ordinary hot scan. The precomputed projection has its own row in the [search study](search-comparison.md).

| Campaign | Measured trials per route per session | Antalya hot | pySigma Lucene |
|---|---:|---:|---:|
| [Local RSigma aggregate](../results/local-20261128.json) | 7 | 38.20 / 40.02 | 18.89 / 18.87 |
| [Hosted SOCathlon aggregate](../results/46235492377/summary.json) | 7 | 12.80 / 12.88 | 5.31 / 6.08 |
| [Hosted SOCathlon search](../results/46283182256/) | 12 | 8.16 / 7.81 | 6.27 / 5.62 |

The [archive checks](evidence.md) confirm that the first and last campaigns used the same million-event input digest, generated hot and Lucene queries, engine images and resource limits. Both counted 500,000 matches. The local host recorded one-minute load averages of 21.21 and 19.79 at session start. The search sessions ran on separate GitHub runners. Their clock surrounds the whole route call, including result shaping. The aggregate clock covers the HTTP request through JSON decoding.

Host, competing work, route mix and trial schedule were not held fixed across campaigns. The samples cannot isolate how much each factor contributed. Comparing 38 ms with 8 ms therefore cannot establish an optimization gain. The [hosted aggregate run](https://github.com/f1b0-gh/socathlon/actions/runs/46235492377) retained only its summary.

## What the local results support

**Antalya was faster than Elasticsearch ES|QL for the fixed-window aggregations tested.** Compared within each session, hot used 32–41% less elapsed time for event count and 39–41% less for approximate distinct. Direct Iceberg used 38–39% and 33–34% less, respectively. All 238 measured executions in the comparison matched the independent oracle. Iceberg beat hot for event count in A and trailed it in B. Those close results make direct Iceberg a credible replay option for this highly compressible, four-file snapshot on local S3. The distinct fixture had at most two selected values per group, so accuracy near a high-cardinality alert threshold remains an open question. [Paired timings and fixture limits](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/docs/performance.md#matched-hot-iceberg-and-elasticsearch)

**Text-search latency depends on where the matches fall.** Lucene led at 19 ms when the substring matched half the corpus. Elasticsearch indexed the keyword field and the hot MergeTree had no text index. In a separate 1.5 GiB engine configuration on unique texts, Antalya’s trigram index beat Lucene for a single match (29–35 ms versus 53–57 ms). Lucene led when about 40% matched (143 ms versus 344–358 ms). In a replay of 524,288 Scenar events with one injected `whoami` match, the trigram index read one of 64 granules. With a match every 69 rows it had to read all 64. [Text-index experiments and Scenar replay](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/docs/performance.md#inverted-text-indexes)

**Repeated event-ID validation was a major CPU cost in the Iceberg runner.** On a different million-event fixture, three rules shared the same 31,250 matching events, all at one timestamp. Both plans read the same four Parquet row groups and 2.53 MB from S3. Reusing a snapshot identity proof cut median server CPU from **4.16 s to 0.42 s** and median elapsed time through confirmation, finding decoding and evidence attachment from **4.73 s to 1.11 s**. The proof won all four pairs and preserved all **2,931 findings and 93,750 contributions**. Issuance took another **0.88 s** on an already protected snapshot. The current proof accepts up to one million rows. [Runner measurements](https://github.com/f1b0-gh/rsigma-antalya/pull/60) · [Fixture generator](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/rsigma-antalya-runner/scripts/iceberg_fixture.py#L175) · [Proof eligibility](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/rsigma-antalya-runner/src/source/identity.rs#L87)

## What the runners verify

The aggregate harness compares the decoded bucket, group and count for a fixed UTC window. The Elasticsearch aggregation has a 10,000-row limit. A complete finding also requires every contributing event in order. The Python fixture checks tenant boundaries and tie ordering separately. Downstream delivery is outside both clocks. [Workload fixtures](../workloads/event-count/) · [Timing and admission rules](methodology.md)

Report the dataset and rule digests, resource limits, cache state and the median for each session. Keep aggregate and complete-finding timings in separate rows. [Reproduce the benchmark](running.md)
