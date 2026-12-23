<p align="center"><a href="../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="observability.pt-BR.md">Português (Brasil)</a></p>

# Structured logs and execution IDs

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

## Control verbosity and retention

The default CLI keeps its usual text diagnostics. The API and Python library
default to warnings and errors. Choose `ERROR`, `WARNING`, `INFO` or `DEBUG`.
Debug also shows request starts and individual job status reads.
Reset with `$env:AEROFLOW_LOG_LEVEL = $null`.

AeroFlow events omit raw rows, filenames, local paths, query strings and
exception messages. Argument parsing, uv and Uvicorn have separate diagnostics.
Keep captured output private. The application does not create log files or
persist execution IDs in SQLite. To investigate a past execution by ID, keep
its logs alongside the [existing journals and manifests](pipeline.md#storage-and-identifiers).
