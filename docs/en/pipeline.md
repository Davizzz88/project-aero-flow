<p align="center"><a href="../../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="../pt-BR/pipeline.md">Português (Brasil)</a></p>

# Pipeline and data contracts

The [CLI](cli.md) and [API](api.md) share the [Python pipeline](../../src/aeroflow/pipeline.py).
The CLI processes local files synchronously. HTTP uploads publish Bronze
first. A queued job continues from those objects through Silver and Gold.
Both paths register the results in the same catalog when they share a root.

## Storage and identifiers

The paths below are relative to the data root. The CLI defaults to `data/`
and accepts `--data-root`. Set `AEROFLOW_DATA_ROOT` to the same directory
for a writable API. Python callers pass `data_root` explicitly.

| Location | Contents | Lifetime |
| --- | --- | --- |
| `bronze/<sha256>.raw` and `<sha256>.json` | Original bytes and provenance | Persistent |
| `silver/<sha256>-v7/` | Accepted and quarantined Parquets, manifest | Persistent |
| `gold/<batch_id>-v2/` | Facts, lineage, quarantine and manifest | Persistent |
| `catalog.sqlite3` | File metadata, jobs, ordered selections, batch IDs, [execution history and progress](observability.md) | Persistent |
| `<layer>/ingestion_runs.sqlite3` | Per-layer attempt journal | Persistent |
| `logs/aeroflow.jsonl` | Structured events for this data root | Rotates at 5 MiB with three backups |
| `bronze/.ingest-stage-*/` | Copy and staged metadata | Temporary |
| `silver/.silver-stage-*/duplicates.sqlite3` | Per-source indexes after a row or memory trigger | Temporary |
| `gold/.silver-stage-*/seen.sqlite3` and `rows.bin` | Compact index and exact row values, only when [coverage cannot rule out copies](architecture-decisions.md#06--gold-deduplication) | Temporary |
| DuckDB connection and views | Query state and aggregates | Session only |

The [catalog](../../src/aeroflow/infrastructure/catalog.py) stores a `file_id`
equal to the SHA-256 of the original file. A `job_id` identifies one HTTP
submission. The `job_files` table preserves order and repeated selections.
A `batch_id` identifies the Gold contract, source selection, repeated copies
and Silver artifact hashes. A retry can produce a new job pointing to the
same verified batch. A `run_id` identifies one recorded attempt in one layer.

Use the Gold manifest to find a source digest, then use `source_sha256` and
`source_row` in the lineage to locate the original data record. Ordinals
start at 1 after the header. A quoted CSV field may span several physical
lines. The manifest and artifacts let readers verify a batch independently
of the catalog.

## Inputs and Bronze

Acquire the [BTS archives](multi-month-validation.md#reproduce-the-selection)
separately. The pipeline expects extracted CSVs. The optional
[`extract_csv`](../../src/aeroflow/ingestion/archives.py) helper selects one
named regular CSV from a ZIP, checks the uncompressed byte limit, rejects
unsafe paths and reserved device names, and writes the basename to the
destination without replacing files. Preserve the archive separately if needed.

[`ingest_local`](../../src/aeroflow/ingestion/local.py) hashes the source,
stages a copy and checks the copied hash, source size and modification time.
The [copy helper](../../src/aeroflow/ingestion/bronze.py) uses an exclusive
hard link for publication. Ingestion verifies any existing object before reuse.

The JSON stores original filename, description, byte count, checksum, object
name and UTC timestamp of the first successful publication or recovery.
Do not put secrets in filenames or descriptions. Different content gets a
new digest even if the filename stays the same. Object and metadata publish
separately. If the second step fails, retry the same content to repair the pair.

## Silver v7

Two in-memory sets track raw rows and candidate keys per source. Before
each block (10,000 rows by default), both migrate to a temporary SQLite
file if the block would take the source past 700,000 rows or the process
already uses 512 MiB of resident memory. The trigger is checked between
blocks. [Decision 07](architecture-decisions.md#07--bound-silver-index-growth)
covers disk space and cleanup.

[`build_silver`](../../src/aeroflow/validation/silver.py) verifies the Bronze
object and adjacent metadata, then rechecks the source hash after processing.
It reads UTF-8 CSVs in batches of 10,000 records by default. The header must
contain each of the 19 [selected columns](../../src/aeroflow/validation/profile.py)
exactly once. Duplicate names anywhere in the header, missing columns, invalid
encoding or a CSV parsing error abort the batch. Extra columns remain in Bronze.

### Field rules

The [Arrow schemas](../../src/aeroflow/validation/silver_schema.py) define accepted
and quarantined records. The [v7 field rules](../../src/aeroflow/validation/silver_v7_field_rules.py)
also govern Gold v2 quality attribution.

| Fields | Interpretation |
| --- | --- |
| `FlightDate` | Required date32, parsed from YYYY-MM-DD or YYYYMMDD. |
| `Reporting_Airline`, `Flight_Number_Reporting_Airline`, `Origin`, `Dest` | Required text. Selected text fields are trimmed and uppercased. |
| `Tail_Number`, `CancellationCode` | Optional text. A cancelled flight may have no assigned aircraft. |
| `OriginAirportID`, `DestAirportID` | Required positive signed int64. Trimmed ASCII digits only, leading zeros allowed. Reference membership is checked separately during an audit. |
| `CRSDepTime`, `CRSArrTime`, `DepTime`, `ArrTime` | Scheduled times required, actual times optional. One to four digits with an optional all-zero decimal suffix. Valid local clocks become minutes, with 2400 stored as 1440 and 0000 as 0. |
| `DepDelay`, `ArrDelay`, `LateAircraftDelay` | Optional finite float64. A diversion requires blank arrival delay. Late-aircraft delay cannot be negative. |
| `Cancelled`, `Diverted`, `DivReachedDest` | Numeric 0 or 1 stored as int8. Only the last can be blank. Simultaneous cancellation and diversion go to quarantine. |

Empty and whitespace-only values count as missing. The token `NA` remains
literal. Invalid clocks, malformed numeric values, non-finite values,
underflow and missing required values cause quarantine. Floating-point
conversion may lose precision. Original values remain in Bronze.
The [BTS reporting directive](https://www.bts.gov/explore-topics-and-geography/modes/aviation/number-40-technical-directive-reporting-time)
and [field dictionary](https://transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ)
provide the source conventions.

### Identity and quarantine

Each record goes to one file. The manifest must reconcile
`input = silver + quarantine` and `silver ≤ candidate_key_eligible ≤ input`.

- `silver.parquet` contains typed records with source digest, ordinal,
  exact-repeat flag, candidate key and candidate-repeat flag.
- `quarantine.parquet` retains provenance, raw JSON, every detected reason
  and duplicate information. A row with the wrong field count retains its
  header and values. A row without a complete candidate key has null key
  and repetition flag.
- `manifest.json` records the version, source hash, creation time, selected
  columns, counts and hashes of both Parquets.

Silver flags later occurrences of the same ordered raw CSV values using
SHA-256 and keeps all copies. The count measures subsequent occurrences.
A separate candidate key hashes the normalized date, reporting airline,
flight number, origin code, destination code and scheduled departure minute.
Airport IDs are outside that tuple. Two different records can share a key,
and a quarantined row can have a complete key. The flag is evidence for
review. Only [Gold](gold-contract.md) excludes exact duplicates across files.

Clock times alone cannot establish timezone, date rollover or aircraft
sequence. Tail numbers and repeated keys cannot establish delay propagation
or causality. Select a single intended source version instead of combining
every directory under Silver.

### Optional diagnostics

`profile_flights` counts flag combinations and blank values per group in
memory. Its reader skips blank lines. Silver preserves blank records in
quarantine. [Flag assessment](../../src/aeroflow/validation/flag_checks.py)
labels each status field with an issue code (`none`, `missing` or
`unrecognized`). The optional
[partition helper](../../src/aeroflow/validation/flag_partition.py) separates
missing or unrecognized flags from rows with both flags set for review.
Those in-memory groups describe two fields only. Silver applies the full
contract above.

## Publication and recovery

Each layer uses the shared [run journal](../../src/aeroflow/infrastructure/runs.py)
and [checksum implementation](../../src/aeroflow/infrastructure/checksum.py).
An OS lock allows one writer per layer directory. The `runs` table records
start, finish, status, source, description, checksum, object and failure type
when available. Failures before locking or journal initialization can leave
no entry.

Silver and Gold verify staged artifacts before a same-filesystem directory
rename. On Windows they retry sharing errors 5 and 32 up to five times,
with at most 1.55 seconds of added waiting. An existing destination or
other error stops the retry. Reruns verify published hashes, counts and
schemas before reuse. Contract changes require a new version.

Ordinary failures clean up staged work. After a process exits unexpectedly,
the next accepted run in that layer marks prior running attempts interrupted
and removes only recorded failed or interrupted stages. The API separately
[recovers its queue](api.md#input-and-execution-contracts). Keep the catalog
and layers together on a trusted local filesystem. Recovery assumes reliable
locking and renames. It does not protect against power loss, deliberate
modification or changes to files during an active read.

---

[API](api.md) · [CLI](cli.md) · [Gold](gold-contract.md) · [Quarterly validation](multi-month-validation.md)
