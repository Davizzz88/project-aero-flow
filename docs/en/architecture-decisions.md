<p align="center"><a href="../../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="../pt-BR/architecture-decisions.md">Português (Brasil)</a></p>

# Architecture decisions

These five decisions describe the current local pipeline. Each record links
to the implementation and a test that exercises the behavior.

[Pipeline](pipeline.md) · [CLI](cli.md) · [REST API](api.md) · [Gold contract](gold-contract.md) · [Quarterly validation](multi-month-validation.md) · [CI](ci.md) · [Observability](observability.md)

## 01 · Preserve original bytes in Bronze

A provider can replace a monthly CSV without changing its name. Overwriting
the previous file would break the link between a published report and the
records that produced it.

[Ingestion](../../src/aeroflow/ingestion/local.py) names the Bronze object after
the SHA-256 of its bytes. It verifies an existing object before reusing it.
When the bytes change, both versions remain available. A reader can follow
`source_sha256` and `source_row` from Gold back to the original observation,
including fields that Silver never selected.

**Trade-off.** Distinct versions consume disk space. The caller must select
the intended version for each period. Immutability is a rule enforced by the
writer. Someone with filesystem access can still alter a file, which is why
verification matters.

**Check.** [The ingestion test](../../tests/test_local_ingestion.py) imports
`flights.csv` twice, changes its contents and imports it again. The first
two calls reuse one object. The third preserves both versions.

## 02 · Share the pipeline between the CLI and REST API

A report generated in a terminal should agree with one requested through
HTTP for the same selection and contracts. Separate implementations would
have to keep ordering, retries and duplicate handling in sync.

The CLI calls Python directly. It publishes local files to Bronze and passes
them to [`process_bronze`](../../src/aeroflow/pipeline.py). The API publishes
Bronze during upload. Its [worker](../../src/aeroflow/jobs.py) calls that same
function when the job runs. Both paths build Silver for each source and
prepare one combined Gold batch.

**Trade-off.** HTTP limits, job state and synchronous terminal errors stay
in their respective interfaces. Sharing code does not share files across
machines. To see CLI publications immediately, point the writable API at
the same data root.

**Check.** [The integration test](../../tests/test_api_processing.py) publishes
a batch via the CLI while the API is running, then submits the same file ID
over HTTP and checks that both paths return the same batch ID.

## 03 · Persist Parquet files and query them with DuckDB

A report may group flights by carrier today and by route tomorrow. Keeping
only summaries would require predicting every combination of filters and
groups. Repeated CSV parsing would also repeat work already done in Silver.

Parquet stores typed, column-oriented data. For each verified batch,
[the query layer](../../src/aeroflow/gold/lineage.py) registers the specific
`lineage.parquet` file through Arrow with an in-process DuckDB connection.
Lineage includes excluded copies, so a query can count retained observations
and report exclusions together. SQLite persists operational state such as
jobs and file IDs.

**Trade-off.** This design needs no separate analytical server. It does
require stable files during queries. A [`GoldSession`](../../src/aeroflow/gold/session.py)
verifies the batch once and reuses a connection. Reopen it to verify the
files again. It provides no snapshot isolation.

**Check.** [The session tests](../../tests/test_gold_prepare.py) compare session
results with standalone queries and verify when changed artifacts are detected.

## 04 · Treat repeated candidate keys as a signal for review

The candidate key combines date, reporting airline, flight number, origin
and destination codes, and scheduled departure minute. Two observations
can match all six fields while reporting different delays. Picking one by
arrival order could silently change a rate.

Silver flags the repetition and keeps both observations. [Gold](../../src/aeroflow/gold/prepare.py)
aligns all original columns by name, including those outside Silver. Only
an exact match of parsed values permits exclusion of an accepted copy.
Lineage links each excluded copy to the retained observation.

**Trade-off.** A correction can survive alongside an earlier observation.
The resulting counts describe retained observations. Counting unique flights
would require a reliable flight identifier or a rule for resolving revisions.

**Check.** [A Silver test](../../tests/test_silver.py) keeps two rows with
`DepDelay` values of `-8` and `12` under the same key. [A Gold test](../../tests/test_gold_prepare.py)
reorders columns and changes one extra field. Only the exact copy is excluded.

## 05 · Separate quarantine from accepted records

A missing airport ID or invalid cancellation flag can change a denominator.
Silently dropping the row hides the defect. Guessing a value can bias a
comparison between airports or carriers.

[Silver](../../src/aeroflow/validation/silver.py) writes accepted rows to
`silver.parquet` and rejected rows to `quarantine.parquet` with provenance,
raw values and reasons. For a completed batch, `input = silver + quarantine`.
[Gold quality reports](../../src/aeroflow/gold/quality.py) count rejections
separately from exact copies excluded after validation.

**Trade-off.** Metrics describe the retained population. Check rejection
counts before comparing periods, especially if one source has many more
rejections. A row can have several reasons. A broken CSV structure or an
invalid header can still stop the entire batch.

**Check.** [The reconciliation test](../../tests/test_silver.py) reads five rows.
Silver accepts four, including one exact repeat, and quarantines one with
several errors. Counting reasons as rejected rows would overstate the loss.
