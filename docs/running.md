# Running SOCathlon

## Inspect the plan

From the repository root, use uv 0.11.17 (the CI version) to select the pinned CPython 3.13.13 and install the dependencies in `uv.lock`. Pydantic validates the fixtures and engine reports in strict mode. After the initial sync, the controls and plan work offline.

```sh
uv sync --locked
uv run --locked --offline python -m unittest discover -s tests -v
uv run --locked --offline python scripts/bench.py plan --profile smoke
uv run --locked --offline python scripts/bench.py plan --profile campaign
```

## Prepare an aggregate run

Use Linux x86-64 with local Docker Engine and a routable Docker bridge, Git, curl with AWS SigV4, rustup/Cargo and uv. Preparation fetches the pinned harness, patched RSigma tree, locked Python wheels and Rust dependencies. Rustup selects the harness's pinned toolchain. A release build can take several minutes. Preparation checks the installed packages, creates a tiny Arrow table and loads the runner's CLI help. It starts no database and collects no samples.

```sh
mkdir -p -m 700 /tmp/socathlon
run_dir=$(mktemp -d /tmp/socathlon/aggregate-XXXXXXXX)
uv run --locked python scripts/bench.py prepare --work-dir "$run_dir/prepared"
```

The work directory must be new. The temporary Cargo target is removed after building. Keep the prepared directory to reuse the same converter and wheel environment across runs.

## Start a timed run

Use a clean SOCathlon commit. The smoke and campaign commands below each start real services. The launcher checks the preparation receipt, Linux Docker CPU/memory and available working disk. Allow at least four host CPUs, 12 GiB total RAM and 6 GiB free **after** building; leave additional space on Docker's storage filesystem for image layers and volumes. Check current free memory and Docker storage on the actual host before scheduling a campaign. Quotas do not reserve cores.

```sh
uv run --locked python scripts/bench.py run --profile smoke --work-dir "$run_dir/prepared" --output "$run_dir/smoke"
uv run --locked python scripts/bench.py run --profile campaign --work-dir "$run_dir/prepared" --output "$run_dir/campaign"
```

Start the campaign after inspecting a successful smoke. Use a new output path for each attempt. Watch `runner.log` for progress. Both profiles select the four-file `time256k` layout. Each query engine gets two CPUs and 4 GiB, Elasticsearch a 2 GiB heap. The local object store and catalogue have separate budgets. Conversion and fixture creation happen outside the query clock. The launcher runs the [pinned upstream harness](https://github.com/f1b0-gh/rsigma-antalya/blob/770bd02a4e2a8689aed7a7e84ea003a4023f6d3c/experimental/sql-performance/run_storage_comparison.py).

| Evidence | What to check |
|---|---|
| `manifest.json` and `sha256.json` | Completion state, profile, host and runner, versions, binary digest and evidence file hashes |
| `engine/report.json` | Complete sessions, source hashes, fixture/layout, and output contracts |
| `engine/<session>/report.json` | Generated queries, refusals, oracle, every warmup/sample, snapshots, physical counters and preparation costs |
| `engine/<session>/cleanup.json`, `iceberg-cleanup.json` | Service and storage cleanup receipts. Inspect named resources if a run was interrupted. |
| `summary.json` | Profile, completion state and, on success, session medians plus the ordered public samples with route, iteration, warmup flag and client time in nanoseconds. |
| `runner.log` | Progress and error details, including failures before the engine report exists |

Archive the evidence and check its hashes before removing the specific run directory. On failure, keep partial evidence and repeat in a fresh output directory. The harness owns its containers, networks and volumes. Never run a global Docker prune as part of a campaign.

## GitHub Actions

Pull requests and pushes to `main` run reference checks and print the campaign plan. A maintainer can choose the mode under **Actions → SOCathlon → Run workflow**.

| Manual mode | Inputs | What the hosted runner does |
|---|---|---|
| `plan` (default) | SOCathlon only | Verify fixtures, the rule and the campaign plan |
| `package-check` | [Private runtime bundle](packaging.md) | Verify and install the package, load the CLI, check the converter's libraries. No services or timing. |
| `smoke-package` | The same package | Run the 8,192-row aggregate cohort without fetching the private sources |
| `campaign-package` | The same package | Run the million-event, two-session aggregate comparison on one hosted VM |
| `smoke-source` | Public Git sources, Rust and Python packages | Build the pinned public baseline and run the same smoke cohort |
| `campaign-source` | The same pinned public sources | Build the engines’ query generator and run the million-event, two-session comparison |

For an installation check with zero benchmark samples:

```sh
gh workflow run benchmarks.yml --repo f1b0-gh/socathlon --ref main -f mode=package-check
```

The aggregate workflow uploads only the public summary for seven days. It excludes generated queries, raw engine reports, logs and source snapshots. Keep full aggregate evidence locally or in a private evidence store. The search and Iceberg workflows publish their own experimental artifacts. [Check the archived measurements](evidence.md) without starting services.

This public repository has GitHub Actions enabled. A standard public `ubuntu-24.04` runner provides four vCPUs, 16 GB RAM and 14 GB SSD. Free space after tool installation and Docker pulls can vary. A hosted smoke tests correctness on that VM. A hosted campaign provides a same-VM comparison. For reference figures, retain the full evidence on a quiet dedicated Linux host with controlled hardware and storage. [GitHub runner specifications](https://docs.github.com/en/actions/reference/runners/github-hosted-runners) · [Manual workflow dispatch](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow)
