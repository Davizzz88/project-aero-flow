<p align="center"><a href="../../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="../pt-BR/api.md">Português (Brasil)</a></p>

# AeroFlow REST API

Upload CSVs, process one or several months together and query verified Gold
batches. The local server has no authentication or user isolation. Run one
Uvicorn worker and keep it on the loopback interface.

Use the `X-Execution-ID` response header to find a request in the
[structured logs](observability.md). Follow queued work separately by `job_id`.

## Process files locally

Use a trusted local data root with hard-link support. In PowerShell, from the
project root, run the following commands.

```powershell
uv sync --locked
$env:AEROFLOW_BATCH = $null
$env:AEROFLOW_DATA_ROOT = "data"
uv run uvicorn aeroflow.api:create_app --factory --host 127.0.0.1 --port 8000
```

Open [Swagger UI](http://127.0.0.1:8000/docs). Expand each operation,
choose **Try it out**, enter the parameters and select **Execute**.
All paths below are under `/api/v1`.

1. Use `POST /files` and choose a local CSV in the `file` field. Copy the
   returned `file_id`. Repeat for each additional month. Use `GET /files`
   or `GET /files/{file_id}` to find previously uploaded files by name.
2. Use `POST /jobs` with the body below, replacing the placeholders with
   real file IDs. For one file, keep just one item in the array.
3. Copy the `job_id` from the 202 response. Check `GET /jobs/{job_id}`
   until `status` is `completed`, `failed` or `interrupted`. For a failure or
   interruption, see [recovery below](#input-and-execution-contracts).
   `GET /jobs` lists the newest requests first.
4. On success, copy the returned `batch_id` into `GET /delays`, choose `group_by=month`
   and execute. Try `GET /rankings` with `group_by=airline` and
   `metric=departure_delay` for the same ID.
5. After restarting, use `GET /batches` to find existing IDs. The
   `GET /batches/{batch_id}` and `GET /batches/{batch_id}/files` operations
   show totals, source IDs, original names when available and repeated
   selections. Each new batch is visible immediately.

```json
{
  "file_ids": ["<july-file-id>", "<august-file-id>"]
}
```

### Input and execution contracts

- Send one UTF-8 CSV as multipart form data per upload. Use the original
  BTS header with all [required columns](../../src/aeroflow/validation/profile.py)
  and at least one record. The upload checks the filename, header and presence
  of data. Silver performs full row validation and quarantine during processing.
- The default file limit is 512 MiB. Set `AEROFLOW_MAX_UPLOAD_BYTES` to a
  positive integer before launch to override it. The server bounds the incoming
  request separately, allowing 64 KiB for multipart framing. Allow extra disk
  space for the temporary upload and Bronze staging copy.
- A file ID is the SHA-256 digest of the original bytes. An identical upload
  reuses the first name and ID. Select 1–100 IDs per job. The pipeline keeps
  repeated selections in provenance and counts the same content once.
- The API queues jobs in `<data-root>/catalog.sqlite3`. One worker processes
  pending jobs in order. While a job is `running`, `current_stage` reports
  `silver` or `gold`. Upload has already published Bronze. A successful job
  records its batch ID atomically with the catalog entry.
- Both job reads include the worker's `execution_id` and `progress` once
  tracking starts. They are null for pending and pre-upgrade jobs. For a
  running job, use `progress.current_source` as a one-based position in
  `file_ids` during Silver. All sources can be complete while Gold still runs.
  See [progress and reuse](observability.md#read-job-progress) for row counts.
- Graceful shutdown waits for active processing. After an abrupt exit the
  next startup marks unfinished running jobs `interrupted` and resumes
  pending jobs. Inspect `current_stage` and `error` on an interrupted or
  failed job. Resubmit its file IDs to retry after resolving the issue.
  Verified artifacts can be reused. A new request has its own job ID.
- Startup indexes existing verified Bronze files and current Gold batches.
  [CLI](cli.md) publications under the same root appear immediately. For
  storage, identifiers and per-layer journals, see the [pipeline guide](pipeline.md).
  Allow several GB of free space when processing multiple months. The
  [quarterly validation](multi-month-validation.md#rest-api-validation)
  records runtime and temporary disk usage.

## Serve an existing selection in read-only mode

From the project root, set the exact directory returned by the CLI or Python
pipeline. For this example, replace the placeholder with your batch ID.

```powershell
$env:AEROFLOW_DATA_ROOT = $null
$env:AEROFLOW_BATCH = "data/gold/<batch_id>-v2"
uv run uvicorn aeroflow.api:create_app --factory --host 127.0.0.1 --port 8000
```

Open [Swagger UI](http://127.0.0.1:8000/docs),
[ReDoc](http://127.0.0.1:8000/redoc) or the
[OpenAPI schema](http://127.0.0.1:8000/openapi.json).
In another PowerShell terminal, try the following requests.

```powershell
$api = "http://127.0.0.1:8000/api/v1"
Invoke-RestMethod "$api/batches"
(Invoke-RestMethod "$api/delays?group_by=month").items | Format-Table month, records, cancelled, diverted
(Invoke-RestMethod "$api/airports?airport_role=origin&airline=AA&limit=5").items
(Invoke-RestMethod "$api/rankings?group_by=airline&metric=departure_delay&minimum_denominator=100").items | Format-Table rank, airline, departure_delay_rate
```

Stop Uvicorn with Ctrl+C. Restart after changing the configured selection.
Setting both environment variables is an error. With neither variable set,
the server starts in read-only mode with an empty selection.

## Read endpoints

In writable mode, dashboards can poll `GET /api/v1/jobs/{job_id}` every two
seconds while the job is pending or running. Stop at a terminal status.
The same response includes `summary` with totals, reuse and alert codes
when tracking finishes. Use `batch_id` for analytics on success.
These optional diagnostics share the same prefix and require writable mode.

| Path | Result | Options |
| --- | --- | --- |
| `/executions` | Most recent executions first, including CLI runs | `limit` 1–1,000 (default 50), `offset` from 0 |
| `/executions/{execution_id}` | One execution and ordered stage attempts | 32 lowercase hexadecimal digits |

Both modes expose these GET requests under `/api/v1`.

| Path | Result | Options |
| --- | --- | --- |
| `/health` | Process liveness, even without data | None |
| `/metrics` | HTTP counters and latency in `http`, persistent aggregates in `catalog` (null in read-only mode) | None |
| `/batches` | Verified IDs, contract versions, source and row counts | None |
| `/quality` | Whole-batch totals and quality by source digest | `batch_id` only |
| `/airports` | Metrics by airport ID | Require `airport_role=origin` or `destination` |
| `/airlines` | Metrics by reporting carrier | Shared filters |
| `/routes` | Metrics by directed airport pair | Shared filters |
| `/delays` | Metrics and delay quantiles | `group_by` accepts `overall` (default), `date`, `month`, `year`, `weekday`, `departure_hour` |
| `/rankings` | Groups ordered by descending rate | Require `group_by` and `metric` |

The last five endpoints accept inclusive `start_date` and `end_date` in
`YYYY-MM-DD`, an exact reporting code in `airline`, positive `origin_id` and
`destination_id`, and an optional `batch_id`. Destination always means the
scheduled destination. Months use the first day of the month.

Each page includes `batch_id`, `total` groups before slicing, `limit` (1–100,
default 50), `offset` (zero-based, default 0) and `items`. The server computes
the entire aggregation before slicing. An empty selection returns no groups,
or one zero-count row for `overall`. Undefined rates are JSON `null`.
See the [Gold contract](gold-contract.md) for denominators, exclusions and
quantiles.

For rankings choose `group_by=airline`, `route` or `airport`. Supply
`airport_role` only for airport rankings, where it is required. The metric
can be `cancellation`, `diversion`, `departure_delay` or `arrival_delay`.
The nonnegative `minimum_denominator` defaults to 0. Ranking precedes
pagination, preserves ties (1, 1, 3) and places undefined rates last with
a null rank.

## Batch selection and errors

The server accepts directories named `<batch_id>-v2` produced by the pipeline.
Each ID is 64 lowercase hexadecimal characters. Clients can only select IDs
configured on the server. To serve several distinct batches, create a local
module such as `local_api.py` with explicit paths and launch it with
`uv run uvicorn local_api:app --host 127.0.0.1`.

```python
import os
from pathlib import Path

from aeroflow.api import create_app

app = create_app([Path(os.environ["JULY_BATCH"]), Path(os.environ["AUGUST_BATCH"])])
```

With multiple batches, supply `?batch_id=<id>` from `/batches` on each data
request. With no configuration, the list is empty. Each data request verifies
the selected batch and opens its own DuckDB connection. Keep files unchanged
during queries. Listing batches verifies every configured batch and fails
if any of them is unavailable.

| HTTP status | Meaning |
| --- | --- |
| 403 | The browser marked the write as originating from another site or origin. |
| 404 | Unknown file, job, execution or batch ID. |
| 409 | A query needs an explicit batch ID or another ingestion holds the Bronze lock. |
| 413 | The file or request exceeds its configured limit. |
| 422 | Invalid query parameters, dates, roles or pagination. |
| 503 | Storage is unavailable, no batch is configured for the query or Gold verification failed. |

Errors use the JSON field `detail`. Validation errors include the offending
fields. Data access errors omit server paths.

---

[CLI](cli.md) · [Pipeline](pipeline.md) · [Gold](gold-contract.md) · [Quarterly validation](multi-month-validation.md)
