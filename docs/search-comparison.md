# Substring and regex comparison

| Workload | Antalya baseline (ms) | Antalya with optimization (ms) | Lucene (ms) |
|---|---:|---:|---:|
| Hot substring count, 500,000 matches | 7.81–8.16 | count projection 3.97–4.59 | 5.62–6.27 |
| Iceberg URL search, 144 occurrences | 52.68–53.29 | file index 29.90–34.72 | 56.87–56.88 |
| Hot + Iceberg regex hunt, 9 events | 17.38–17.59 | trigram prefilter 18.82–19.20 | 9.82–10.42 |

Ranges span two session medians. The URL and count comparisons use pySigma Lucene. The regex control uses handwritten ClickHouse SQL with RE2 and a native Lucene regexp. [CI run and samples](https://github.com/f1b0-gh/socathlon/actions/runs/46283182256)

Two independent GitHub-hosted sessions use the pinned RSigma converter, ClickHouse and Elasticsearch images. Each query engine has two CPUs and 4 GiB. Timings cover the client request, response decoding and any required result shaping. Each route runs two warmups and twelve measured trials in rotating order. The three-route studies use all six orders twice. Only executions returning the independent expected result qualify.

- **Broad count.** One million events contain eight distinct raw values of `E`. Four values match the generated Sigma substring predicate. The specialized count groups by raw `E`, then sums the stored frequencies for values satisfying that same predicate. Only an unscoped scalar count depending solely on `E` qualifies. Require 500,000 matches, eight projected rows in the query log, and a lower median than the ordinary hot scan in both sessions. Record synchronous materialization time and on-disk projection bytes.
- **Selective URL.** Load Elasticsearch from the eight original Parquet files and retain raw URLs in source. Index the URL as a lowercase-normalized keyword. Use the pySigma Lucene query and the same site and half-open time range as the pinned Iceberg scan. Return every ordered occurrence and event ID. Check the 144 pairs, including the Unicode file that fails the ASCII coverage check and the file deliberately omitted at build time. Include the live Puffin planner call in each indexed timing.
- **Scoped regex.** The 49-hour logical corpus has 12,000 archive and 1,009 resident rows, including a hot/archive duplicate, gram false positives, out-of-scope rows, an exclusive upper endpoint and a hot ingestion fence. Timed routes return nine sorted, distinct ID/message pairs. Untimed controls compare all ten source occurrences. The archive uses four time-clustered files in one unpartitioned snapshot on local S3. The hot table has a trigram index enabled on both SQL routes. Compare raw RE2 with and without the two mandatory trigrams on the resident branch. Use a Lucene whole-term regexp on the raw keyword, with explicit ASCII digit ranges and surrounding wildcards for equivalent substring matching on this corpus. Include response transfer and deduplication on the Lucene route.

For promotion of a regex optimization, require identical outputs, confirmed hot pruning and a positive paired median time saving with at least nine of twelve faster trials in **each** fresh session. A single scoped regex cannot establish a general Sigma regex rewrite. Preserve the plain route and publish the trial as a detailed result if it does not meet the gate.

The GitHub workflow produces an artifact per session containing measurements, query IDs, read counters and physical setup. The checks use the original event identities independently of engine estimates.

Download both session artifacts into a common directory and run `python3 experiments/search_report.py DIRECTORY` to verify every recorded median against the twelve samples per route and reproduce the two-session ranges, paired time savings and promotion checks. The report checks that all six files came from the same RSigma revision, SOCathlon revision, workflow run and attempt. For the published run linked above, download both artifacts from that run and add `--legacy`. Its files predate embedded workflow identities.

## Complete engine comparison

The `matrix` workflow profile compares single-tier and mixed-tier reads of the same logical events. Each host prepares its own fixtures and runs two warmups and twelve measured queries per admitted route. A pySigma route must return the same scoped identities or aggregate tuples as the independent oracle. The artifact retains the reason when a route is refused.

The mixed aggregate reads a disjoint split of a million-event source. The high-cardinality distinct fixture puts 500,000 selected values into one group and records exact and approximate results separately. The URL case compares all 144 ordered occurrences, including repeated event IDs. It checks the raw pySigma ClickHouse query and preserves any difference. Its timed route maps the same Sigma field to a stored `lowerUTF8(url)` column, matching the lowercase keyword mapping in Elasticsearch on this fixture. The artifact includes the DDL and generated queries. The regex case checks all ten source occurrences before comparing the nine deduplicated results; hot-only and Iceberg-only controls each contain the complete input from both tiers.

Select `matrix` when dispatching `search-comparison.yml`. The verification job recomputes all medians from the two session artifacts, checks the input and workflow identities, and writes `matrix-results.json`. To reproduce it locally, run `python3 experiments/matrix_report.py DIRECTORY` with `search-A/` and `search-B/` under that directory.
