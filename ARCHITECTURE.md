# How SOCathlon checks a result

SOCathlon has three execution paths. Each defines what an answer must contain before a timing can be compared.

| Entry point | Who owns the data and the check | Output |
|---|---|---|
| [Offline controls](scripts/controls.py) | SOCathlon reads the [hand-labelled cases](workloads/) through [strict models](scripts/models.py) and computes answers in Python. | Pass or a fixture error. No engine samples. |
| [Aggregate launcher](scripts/bench.py) | The pinned RSigma harness generates the scaled corpus, starts services and checks query results. SOCathlon checks the report for completeness. | A local run directory and a public summary. |
| [Search campaign](experiments/search_campaign.py) and [Iceberg guard](experiments/iceberg_guard_bench.py) | SOCathlon prepares each experiment, calls the pinned services and checks each response against the workload’s expected output. | Session JSON with timings, physical counters and setup details. |

## How a URL search becomes a sample

The Python driver records a sample only after the ordered occurrence and event IDs match the fixture, including repeated event IDs.

```mermaid
sequenceDiagram
    accTitle: Checking a URL search
    accDescr: The driver times an engine request, checks all returned pairs, and abandons the cohort on a mismatch.
    participant Driver as Python driver
    participant Route as URL function
    participant Engine as Query engine
    loop Each route and trial
        Driver->>Route: Start clock and call route
        Route->>Engine: HTTP query with site and time filters
        Engine-->>Route: JSON response
        Route-->>Driver: Decoded pairs
        Note over Driver,Route: Stop clock and compare ordered pairs
        alt Exact match
            Note over Driver,Route: Keep sample in memory
        else Mismatch
            Note over Driver,Route: Abort this cohort
        end
    end
    Note over Driver,Engine: Verify physical reads in the Antalya query log
    Note over Driver,Route: Write session JSON only if checks pass
```

1. The [search workflow](.github/workflows/search-comparison.yml) builds the pinned converter and index helper. Each job calls the driver for a session, A or B. The driver creates a temporary work directory and opens the RSigma service and Iceberg contexts. They own the containers and storage for that invocation.
2. The [fixture generator](experiments/iceberg_guard_fixture.py) writes eight Parquet files. Before querying either engine, it computes the 144 expected pairs for Paris, timestamps in `[1000, 2000)` ms and URLs containing `attack` after lowercasing. It checks the imported files against an Iceberg snapshot. The [URL routes](experiments/search_substrings.py) load Elasticsearch from those same files.
3. For each trial, the driver starts the clock before calling a route. The indexed Antalya route first asks a [persistent helper](experiments/iceberg_guard_plan.py) over stdin and stdout which files can be skipped. It still applies the full predicate. Elasticsearch returns sorted pairs and an exact hit total. The driver rejects timeouts, failed shards and truncated hit lists.
4. The driver stops the clock after the route returns, then checks the pairs. Replacing one pair with a duplicate fails even if the total stays at 144. The driver joins Antalya query IDs to physical read counters after the trials. The scan must read eight files and the indexed route three. A failure prevents a successful URL file for that invocation. Other cohorts may still have files.
5. The driver writes the session JSON outside the temporary directory. The [search reporter](experiments/search_report.py) and [matrix reporter](experiments/matrix_report.py) check the two sessions and recompute medians from twelve trials per route. The [archive guide](docs/evidence.md) explains how to check historical files offline.

[URL scope and duplicate tests](experiments/matrix_url_test.py) · [Trial order and completeness](experiments/search_test.py) · [Cross-session checks](experiments/matrix_report_test.py)

## Where aggregate checks stop

The [aggregate workflow](.github/workflows/benchmarks.yml) runs fixture checks and prints a plan on pull requests. A manually selected timing mode prepares the [pinned runtime](scripts/bundle.py) or installs a verified bundle. The launcher checks the preparation receipt, working tree and host before launching RSigma as a child process.

RSigma compares decoded counts and grouped rows against its own fixture. SOCathlon checks the profile, layout, required routes and every iteration and warmup flag in the resulting report. A duplicated sample fails validation. Once the launcher creates the run directory, it records failures during execution as incomplete and retains diagnostics. Only complete reports get public medians. See the [failure tests](tests/test_protocol.py) and [run directory contents](docs/running.md#start-a-timed-run).

The aggregate report cannot answer which events contributed to Alice’s finding. The [event-count control](workloads/event-count/) tests that separately in Python. The [detection protocol](docs/detection.md#what-the-runners-verify) defines the evidence needed for a cross-engine comparison.
