<p align="center"><a href="../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="observability.pt-BR.md">Português (Brasil)</a></p>

# Logs, progress and operational metrics

Set `AEROFLOW_LOG_LEVEL=INFO` to follow a run. AeroFlow writes one JSON
object per event to **stderr**. CLI results stay on **stdout**. Each event
includes a UTC timestamp, level, event name and `execution_id`.

## Follow a local pipeline

Use PowerShell 7 from the project root. Replace the path with a local CSV.
The redirection replaces `pipeline.log` in the current directory.

```powershell
$env:AEROFLOW_LOG_LEVEL = "INFO"
$source = "path/to/flights.csv"
$result = uv run --locked --quiet aeroflow pipeline --source $source --data-root data 2> pipeline.log | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw "Check pipeline.log" }
$result.gold
Get-Content pipeline.log | ForEach-Object { $_ | ConvertFrom-Json } |
    Select-Object event, execution_id, run_id, duration_seconds, reused
```

Filter by `execution_id` to follow one command. Each stage gets a separate
`run_id` once its SQLite journal records the attempt. Look up that ID in
`<data-root>/<layer>/ingestion_runs.sqlite3`. A failure before the journal
opens can have an execution ID without a run ID.

- `run.started` links the attempt to its stage. A stage's `.completed` event
  includes elapsed seconds and `reused`. A repeated command gets a new
  execution ID even when all three stages reuse existing artifacts.
- `silver.completed` reports input, accepted and quarantined rows.
  `gold.completed` reports retained rows, quarantine and exact exclusions.
  Reuse reports the verified artifact's counts. Avoid summing them as new work.
- On failure, find the first stage ending in `.failed`. The same exception
  may also end the pipeline and command. Count the execution once.
  Recovery events identify the interrupted attempt or job by its old ID.
  Their execution ID belongs to the operation that detected the interruption.

## Trace an HTTP request and a queued job

Start the local server in a separate PowerShell terminal. The Uvicorn
options reduce unrelated server output. Follow the [upload example](api.md#process-files-locally).

```powershell
$env:AEROFLOW_LOG_LEVEL = "INFO"
$env:AEROFLOW_BATCH = $null
$env:AEROFLOW_DATA_ROOT = "data"
uv run --locked --quiet uvicorn aeroflow.api:create_app --factory --host 127.0.0.1 --no-access-log --log-level warning
```

1. Read the server-generated `X-Execution-ID` response header. Use it to find
   `http.completed` or `http.failed`, including the status and duration.
   A handled 4xx response completes the HTTP exchange. A 5xx response is
   logged as a failure. The route is a template or null before routing.
2. For `POST /files`, match `file.uploaded` to `source.selected` by `file_id`.
   The upload already published Bronze.
3. For `POST /jobs`, match `job.queued` to `job.started` by `job_id`. The
   worker starts a separate execution. Its Silver and Gold events carry
   the job ID. A successful `job.completed` gives the `batch_id`.
4. Look for that batch ID in `batch.selected` when investigating a later
   analytical query. Each request, including polling, has its own execution ID.

## Read job progress

Poll `GET /api/v1/jobs/{job_id}`. The body contains the worker's
`execution_id`. The response header identifies the poll itself. Before the
worker starts tracking and for historical jobs, `execution_id` and `progress`
are null. During processing, read these fields in `progress`.

| Field | Meaning |
| --- | --- |
| `current_source` | One-based position in the selection while Silver runs, otherwise null |
| `completed_sources`, `total_sources` | Completed Silver selections, including reuse, and number submitted |
| `processed_rows`, `quarantine_rows` | Rows newly processed by Silver and the quarantined subset |
| `reused_rows` | Rows in verified Silver results reused for this selection |
| `gold_processed_rows` | Rows read during a new Gold build, counted separately |
| `elapsed_seconds` | Time since processing started, excluding queue wait. An abrupt exit can leave the duration unknown |

Intermediate counts update at buffer or source boundaries, at most once a
second per stage. Stage completion saves the final counts immediately.
For example, selecting the same new 100-row file twice completes two sources.
Silver processes 100 rows and reuses 100. Gold reads 100 unique source rows.
Wait for `status=completed` before querying the batch.

## Inspect local history

Opening a catalog adds `executions` and `execution_stages` to
`<data-root>/catalog.sqlite3`. Existing files, batches, jobs and
[layer journals](pipeline.md#storage-and-identifiers) remain intact.
The catalog retains summaries for new CLI stage and pipeline runs,
Python pipeline runs, uploads that reach Bronze and worker jobs, even with
logging disabled. The worker recovers interrupted jobs at startup. A new
run or worker startup checks local locks before marking other runs interrupted.

Use the same data root as the CLI or API. Run this Python example from the
project environment.

```python
from pathlib import Path
from aeroflow.infrastructure.catalog import Catalog

store = Catalog(Path("data")).operations
print(store.metrics())
for run in store.history(limit=5):
    print(run, store.stages(run["execution_id"]))
```

The execution summary groups counts and mean durations by kind and status.
Queue metrics include job counts, mean wait until start and mean duration.
Stage metrics separate fresh and reused artifacts. Bronze reports bytes.
For fresh successful builds, throughput divides total input rows by total
stage seconds. Quarantine rate divides quarantined rows by input rows.
An unavailable rate is null. Interrupted or failed stages may have partial counts.

Within the running API, `app.state.http_metrics.snapshot()` returns counts,
4xx and 5xx responses, mean latency and p95 in seconds by method and route
template. The p95 uses up to the latest 1,024 durations per group. These
statistics reset when the application restarts. Polling adds no catalog rows.

## Control verbosity and retention

The default CLI keeps its usual text diagnostics. The API and Python library
default to warnings and errors. Choose `ERROR`, `WARNING`, `INFO` or `DEBUG`.
Debug also shows request starts and individual job status reads.
Reset with `$env:AEROFLOW_LOG_LEVEL = $null`.

AeroFlow events omit raw rows, filenames, local paths, query strings and
exception messages. Argument parsing, uv and Uvicorn have separate diagnostics.
Keep captured output private. File logging is optional. Set
`$env:AEROFLOW_LOG_DIR = "data/logs"` before launch to write
`data/logs/aeroflow.jsonl`. The file defaults to INFO and respects
`AEROFLOW_LOG_LEVEL`. AeroFlow rotates at 5 MiB and keeps three backups.
An unavailable log directory does not stop processing. Clear the setting
with `$env:AEROFLOW_LOG_DIR = $null`. Rotation leaves catalog history intact.
