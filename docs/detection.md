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

These results are consistent with the work each query performed. ClickBench’s combined score weights loading, storage size, cold queries and hot queries. A complete-finding comparison measures the time to return the same finding and all of its evidence on Elasticsearch and Antalya. Downstream delivery is outside that clock. [ClickBench methodology](https://github.com/ClickHouse/ClickBench#methodology)

## What the runners verify

The aggregate harness compares the decoded bucket, group and count for one tenant and a fixed UTC window. The full-finding contract also requires every contributing event, in order. The Elasticsearch aggregate query returns bucket, group and count with a 10,000-row limit. Its timing therefore measures the aggregate result. The workload fixtures specify the additional evidence, tenant boundaries and tie ordering required to compare complete findings. [Workload fixtures](../workloads/event-count/) · [Timing and admission rules](methodology.md)

Report the dataset and rule digests, resource limits, cache state and the median for each session. Keep aggregate and complete-finding timings in separate rows. [Reproduce the benchmark](running.md)
