# Substring and regex comparison

These timings come from [search run 46283182256](https://github.com/f1b0-gh/socathlon/actions/runs/46283182256). Each range spans the medians of two GitHub-hosted sessions. The ranges describe variation between those sessions only. [Saved samples](../results/46283182256/) · [Offline verification](evidence.md)

| Workload | Antalya baseline (ms) | Antalya with optimization (ms) | Elasticsearch Lucene (ms) |
|---|---:|---:|---:|
| Hot substring count, 500,000 matches | 7.81–8.16 | count projection 3.97–4.59 | 5.62–6.27 |
| Iceberg URL search, 144 occurrences | 52.68–53.29 | file index 29.90–34.72 | keyword 56.87–56.88 |
| Hot + Iceberg regex hunt, 9 events | 17.38–17.59 | trigram prefilter 18.82–19.20 | 9.82–10.42 |

Each query engine had two CPUs and 4 GiB. Each route ran two warmups and twelve measured trials, one request at a time. The three-route studies used all six orders twice per session. OS and metadata caches could warm. Times include the client request, decoding and result shaping. Preparation costs are separate. The fixtures are synthetic and the comparison says little about cold starts, tail latency or concurrent searches.

## What each query did

**Broad count.** The ordinary hot scan read one million rows. Only eight distinct values of `E` occur, and four match. The projection precomputed each value’s frequency, so the query read eight stored rows and summed the matching frequencies. Building the projection took 33.94 / 34.60 ms in sessions A / B and used 443 bytes on disk each time. It returned 500,000 in every trial and beat the ordinary scan in 11 of 12 pairs in each session. This shortcut applies to an unscoped scalar count depending only on `E`. Its benefit on high-cardinality telemetry remains unmeasured. [Why the earlier local scan took 38–40 ms](detection.md#why-the-substring-times-differ)

**Selective URL.** The Iceberg file index could skip five of eight files. The 144 matches were concentrated in three files, 48 per file. One held a Unicode match (`ATTACK`) and one was deliberately unindexed. Both had to be scanned. The indexed timer includes a live planner call, while the roughly 665 ms index build sits outside the clock. Elasticsearch used a lowercase-normalized `keyword` field and a pySigma Lucene query. Both engines read the same source events and returned every ordered occurrence and event ID for Paris in `[1000, 2000)` ms. This compares different physical indexes on a favorable layout for file pruning. The [all-file beacon controls](iceberg-guard.md) show how the effect changes when pruning is impossible.

**Scoped regex.** The 49-hour corpus has 12,000 archive rows and 1,009 hot rows, including one duplicate across tiers, false positives for the trigrams, out-of-scope events, an exclusive upper endpoint and a hot ingestion fence. Untimed controls compare all ten source occurrences. Timed routes deliver nine sorted, distinct ID/message pairs. Four time-clustered files form one unpartitioned archive snapshot on local S3. Both SQL routes use the same trigram-indexed hot table. Handwritten RE2 SQL runs with or without two mandatory trigrams on the hot branch. The Lucene regexp uses a raw keyword, explicit ASCII digit ranges and surrounding wildcards, with transfer and deduplication inside the clock.

Lucene led this small regex test. The prefilter reduced hot reads but beat plain SQL in only 1 of 12 pairs in A and 3 of 12 in B. It failed the promotion rule, which requires identical answers, fewer hot marks, positive median paired time savings and at least nine faster pairs in **each** session.

## Elasticsearch wildcard route

The [current URL code](../experiments/search_substrings.py) also loads a [`wildcard` field](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/keyword#wildcard-field-type). **There is no timing for this route in the published runs.** It preserves the raw URL, lowercases a second copy at load time to handle the Kelvin sign and issues a native [wildcard query](https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-wildcard-query) for `*attack*`. Both Elasticsearch routes share the index, site and time filters, sort and exact hit checks. The recorded load time covers both fields together. The reporter requires samples for both routes when that mapping is present.

## Single and mixed storage tiers

The separate [matrix run](../results/46290512796/) compares reads of the same logical events from a single tier or a disjoint split across hot and Iceberg. The raw pySigma ClickHouse URL query returned 96 of 144 pairs in both sessions, missing the 48 Unicode matches. Only the version mapped to a stored `lowerUTF8(url)` column qualified for timing. The artifacts preserve the failed check, DDL and queries. The regex controls place the complete input on each single tier and check ten source occurrences before deduplication.

### Approximate distinct accuracy

In the [wide fixture](../experiments/matrix_counts.py), four rows out of every eight match. Each value is the unique event ID. The exact count in the single group is 500,000. The original matrix checked estimates against prior outputs from the pinned engines. That check detects regression. The [reporter](../experiments/matrix_report.py) now measures the signed error of the saved observations against the exact count.

| Route | Observed estimate in both sessions | Error | Relative error |
|---|---:|---:|---:|
| Antalya hot, Iceberg, mixed and projected | 500,412 | +412 | +0.0824% |
| Elasticsearch ES&#124;QL | 503,015 | +3,015 | +0.6030% |

These errors describe one group at one cardinality. The experiment cannot establish how often an estimate would cross a real alert threshold.

The [workflow](../.github/workflows/search-comparison.yml) offers `search` and `matrix` profiles. Its matrix verification job checks both sessions’ input and workflow identities and recomputes the medians. The [archive guide](evidence.md) gives commands for both reports using the checked-in JSON.
