# Checking the published results

The [results directory](../results/) holds saved measurements. From the repository root, use [uv](https://docs.astral.sh/uv/) to check the archive and print the search reports. These commands read files locally and start no benchmark services.

```sh
uv run --locked python -m unittest discover -s tests -p test_evidence.py -v
uv run --locked python experiments/search_report.py results/46283182256 --legacy
uv run --locked python experiments/matrix_report.py results/46290512796
```

The [archive tests](../tests/test_evidence.py) check every JSON file against [SHA-256 digests](../results/SHA256SUMS). They recompute session medians from client times, excluding warmups. For Iceberg they also check the ordered identity digest of every response against the saved expected pairs. The search reports retain timings and expected answers, but cannot replay the original engine responses.

| Measurement | Retained evidence | Origin |
|---|---|---|
| Local aggregate, 28 November 2026 | [Timing extract](../results/local-20261128.json) with 238 samples and 68 warmups, engine statistics, host pressure, input and query hashes | [RSigma local study](https://github.com/f1b0-gh/rsigma-antalya/blob/b8e5319ed8211aeffe4d115add7606c0723f8b99/docs/performance.md#matched-hot-iceberg-and-elasticsearch) |
| Hosted aggregate | [Summary only](../results/46235492377/summary.json). The workflow uploaded no individual trials, so the medians cannot be recomputed here. | [Run 46235492377](https://github.com/f1b0-gh/socathlon/actions/runs/46235492377) |
| Direct Iceberg | [Both sessions](../results/46246420986/) including counters, corpus, plans and environment. The JSON with counters includes each raw timing. | [Run 46246420986](https://github.com/f1b0-gh/socathlon/actions/runs/46246420986) |
| Broad count, URL and regex | [Original search A and B files](../results/46283182256/) | [Run 46283182256](https://github.com/f1b0-gh/socathlon/actions/runs/46283182256) at `889d4a88555d3327c3a49406eaaf7b794d2ca5b9` |
| Single and mixed tiers | [Original matrix A and B files](../results/46290512796/) with measured estimates, generated queries and admission decisions | [Run 46290512796](https://github.com/f1b0-gh/socathlon/actions/runs/46290512796) |

The local extract preserves execution order and nanosecond timings from RSigma's compressed report. It omits logs, full queries, service identifiers and per-trial host snapshots. Each value in `queries` hashes the generated query list encoded as compact, key-sorted JSON. The tests compare the hot and Lucene count query hashes, input digest, engine images and budgets with both hosted search sessions.

Only the original search files need `--legacy`. They predate embedded workflow identities. The reporter still checks session labels, RSigma revision, matching input identifiers and trial numbers. The following SHA-256 digests identify the original GitHub artifact ZIPs checked before extracting the JSON.

| Run | Artifact | ZIP SHA-256 |
|---|---|---|
| 46283182256 | search-A | `93f81a0157bb773d5dd07cbf887cca4289a7337082f30dc607152b46cb4da612` |
| 46283182256 | search-B | `a2daf4a9986885a8b3e3850b2ced11ad81412e4f5d7b2788bdf0ea98ac1efd85` |
| 46290512796 | search-A | `3d2f3e9ac7032daf188a2d0365f7e7707aaf95e3104dca9e5aba6664e0f197a9` |
| 46290512796 | search-B | `cd171fd088bafdd26bd571d7a9da15258e604c3c6d089a28d92d1933abbf6ea2` |
