<p align="center"><a href="../../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="../pt-BR/annual-benchmark.md">Português (Brasil)</a></p>

# Annual benchmark · January–December 2025

The 12 BTS files contained **7,001,619 records** in 3,169,093,156 bytes.
With [configuration C](#annual-validation-of-configuration-c) integrated into
the pipeline, runtime fell from **2 h 32 min 16 s** to **15 min 30 s** on the
same machine (**89.82%**). The Gold batch ID and all three Parquet files
remained identical.

[Gold](../../src/aeroflow/gold/prepare.py) accounted for **91.69%** of the
reference wall time. Of the 35,573 pipeline samples, 32,125 pointed to
`seen.execute` in `_lineage_record` (**90.31% of samples**). The temporary database
reached **11.45 GB** before cleanup. The [Gold investigation](#gold-investigation)
details the observed cost and the three alternatives tested. The
[isolated benchmark](#isolated-deduplication-benchmark) measures the additional
cost of deduplication. The `aeroflow benchmark` command times queries on an existing batch.

The [Silver scale tests](#memory-scale-and-parallelism) cover large files,
SQLite migration and the annual run with three workers.

The [sequential candidate validation](#sequential-candidate-validation)
took **7 min 01 s**. The [final query diagnosis](#final-query-diagnosis)
explains the uniqueness check now used by the application.

**Reading this history.** The current pipeline uses the [sequential Silver
writer and analytical check](architecture-decisions.md#07--bound-silver-index-growth).
The figures below describe the versions measured at each stage. In particular,
`production-01` was the Gold C milestone before the Silver changes.
Replaying a command with today's code measures the current implementation.
For historical scripts and baselines use the corresponding revision and
fresh output directories.

## Annual validation of configuration C

Reference A indexed every row in SQLite. Experiment C tested date coverage
inside the benchmark process. The last column measures the
[integrated implementation](../../src/aeroflow/gold/dedup.py) through the normal pipeline.
Each run built 25 stages in a fresh directory and replayed the selection in the same process.

| Measure | Reference A | Experiment C | Integrated C |
| --- | ---: | ---: | ---: |
| Bronze | 5.98 s | 7.25 s | 6.57 s |
| Silver | 752.08 s | 777.80 s | 784.81 s |
| Gold | 8,377.06 s | 137.48 s | 137.50 s |
| **Full pipeline** | **9,136.09 s** | **923.57 s** | **929.81 s** |
| Records per second | 766 | 7,581 | 7,530 |
| Process CPU | 1,653.56 s | 915.72 s | 919.11 s |
| Sampled peak RSS | 341.59 MB | 417.30 MB | 407.36 MB |
| Process reads | 328.22 GB | 118.78 GB | 118.78 GB |
| Process writes | 172.59 GB | 74.05 GB | 74.05 GB |
| Peak temporary Gold SQLite size | 11.45 GB | 12,288 bytes | 0 bytes |
| Replay with 25 reused stages | 19.21 s | 15.14 s | 15.61 s |

**Direct path.** The coverage check took 0.402 s within Gold. All 365 dates
were disjoint across sources and Silver flagged no internal copies. The
experiment still created an empty database. Integrated C skips both the
database and the auxiliary file. Compared with A, Gold time fell **98.36%**
and peak process memory rose **65.77 MB**. [Silver](#silver-diagnostics) now accounts for **84.41%**
of total runtime. The [integrated Silver trial](#integrated-silver-trial)
measured the next optimization in an experimental **6 min 43 s** run.

**Equivalence.** The [independent comparison](../../scripts/compare_gold_years.py)
confirmed the same batch, manifest, checksums of all three Parquet files and
audit results. It compared the overall summary and every group across 12 months,
14 carriers and 6,938 routes. Median query times for integrated C were 5.05 s,
7.30 s, 9.79 s and 12.13 s respectively.

**Control with copies.** We generated two pairs of CSV files with 10,000 inputs
per pair using [make_fixture](../../scripts/benchmark_gold_dedup.py). At 10% and
100% overlap, integrated Gold chose the compact index and excluded 500 and
5,000 copies respectively. Manifests, checksums, quality results and metrics
matched the reference. The [tests](../../tests/test_benchmark_year.py) also
cover quarantine, interruption and reuse.

**Limits.** Each column represents one run at a different time in the same
environment. Total time includes local reads and publication. We timed the
audit (13.51 s for integrated C) and queries separately. Replay reused all 25
stages without repeating the decision. The 2025 run does not measure compact
index performance at annual scale with overlapping inputs.

To compare the [integrated run](#how-to-reproduce-this-run) with the reference,
use historical output from A in `annual-01`. To recreate it, run the same
annual command in a separate checkout of commit `9d408be` with the same CSV
files and environment, writing to `annual-01` instead of `production-01`.
Running the annual script twice on the current version measures C twice.

```powershell
uv run --locked python -m scripts.compare_gold_years --reference data/bts-2025/annual-01 --candidate data/bts-2025/production-01 --output data/bts-2025/production-01/comparison.json
```

## Interpreting the experiments

In the [three-way comparison](#comparing-the-three-configurations), the compact
index reduced runtime in every pair with copies. Coverage alone skipped
the index for 2025. The
[architecture decision](architecture-decisions.md#06--gold-deduplication)
records the criteria for preserving the current contract.

| Question | Evidence | Limit |
| --- | --- | --- |
| [Can we skip the index?](#option-6--date-coverage) | Yes in all three scenarios with disjoint dates. Median time fell by 86.6% to 92.4%. | All eight scenarios with copies fell back to the original SQLite implementation. |
| [What if we need to compare rows?](#option-3--compact-index-with-exact-confirmation) | The compact index reduced median time by 29.0% to 54.9% across the eight scenarios with copies. | The auxiliary file requires space and rereads. Samples with copies reached 100,000 inputs. |
| [Can we reuse months?](#option-7--incremental-gold) | Adding December took 1.403 s at the median, down from 16.905 s with a full rebuild, by reusing 11 partitions. | The reference rebuild also used partitions. Timing excludes Gold v2 publication. |

The table's ranges compare medians across three pairs per scenario against each
experiment's own SQLite reference. The deduplication experiments used the
same CSVs in separate runs. Each batch takes only one of the two paths.
The gains cannot be added or used to predict full pipeline runtime.
The annual batch contains no copies and cannot exercise the compact index
on its own in configuration C.

## What the measurements cover

The [benchmark script](../../scripts/benchmark_year.py) calls `run_pipeline_many` with
twelve local CSVs in calendar order. The first pass creates a data root. The replay
uses that same directory and repeats the selection in the same Python process.
The OS file cache remains enabled. Each pass includes Bronze, Silver, Gold and
catalog registration. Download, extraction, interpreter startup, the audit and
analytical queries are outside the pipeline timer.

### Time and resources

The December 24, 2026 reference run used the pipeline at `be5d06a` on Windows 11,
Ryzen 5 5600 (6 cores, 12 logical processors), 16 GB of RAM and an NVMe SSD.
Python 3.14.2, PyArrow 26.0.1, DuckDB 2.0.1, pandas 3.1.2 and psutil 7.2.2.
Storage units are decimal.

| Measure | First run | Replay |
| --- | ---: | ---: |
| Bronze, 12 sources | 5.98 s | 10.60 s |
| Silver, 12 sources | 752.08 s | 3.67 s |
| Gold, 1 batch | 8,377.06 s | 3.40 s |
| Full pipeline including orchestration | 9,136.09 s | 19.21 s |
| Process CPU time | 1,653.56 s | 14.45 s |
| Sampled peak RSS during the pipeline | 341.59 MB | 224.43 MB |
| Process reads | 328.22 GB | 21.58 GB |
| Process writes | 172.59 GB | 3.17 GB |
| Reused stages | 0 of 25 | 25 of 25 |

The first pass averaged 766 records/s. The temporary SQLite file in Silver
reached 153.08 MB. After processing, the Bronze, Silver and Gold directories
occupied 3.17 GB, 617.36 MB and 1.31 GB respectively, in addition to the source
files and catalog. Replay still reads and verifies data. Bronze stages a copy
and calculates a hash even when the source has already been published.
This stage took longer on the second pass.

During this run, additional observations of catalog progress and the size of
`seen.sqlite3` showed Gold slowing down. Between 1,450,000 and 2,435,000 rows,
throughput averaged 1,037 rows/s and the database grew from 2.38 to 3.98 GB.
Between 5,945,000 and 6,965,000 rows, throughput averaged 598 rows/s and the
database grew from 9.73 to 11.39 GB. The roughly 42% drop between windows
warrants investigating how the cost per row varies with index size.

### Gold investigation

In 2025, all 7,001,619 accepted rows went through `INSERT OR IGNORE`.
Each row created a new entry. The additional lookup for the retained copy
only runs when an insert encounters a duplicate. The annual run never took
that path. Reading `lineage.parquet` confirmed that every row points back
to its own source and position.

To measure the space used by the key, we recreated the `seen` table in memory
with SQLite 3.50.4. We followed source hash order in the Gold manifest and
passed the first 1,000 rows of each file through `_lineage_record`. The JSON
representation of the 110 original fields, aligned by column name, averaged
588 bytes per row. The primary key `(hash, raw)` contains that entire string,
which also appears in the table.

| Structure in the 12,000-row sample | 4,096-byte pages | Allocated bytes |
| --- | ---: | ---: |
| Table `seen` | 2,395 | 9,809,920 |
| Unique index `sqlite_autoindex_seen_1` | 2,397 | 9,818,112 |
| Catalog `sqlite_schema` | 1 | 4,096 |

We used `dbstat` through APSW 3.55.0.0 to sum `pgsize` by structure in a
serialized copy of the in-memory database. The index occupied half of that
sample. The internal breakdown of the deleted annual database is unknown.
Stack sampling also cannot separate CPU time, cache activity and I/O waits
inside `seen.execute`. The test below estimates the added cost of using the index.

#### Isolated deduplication benchmark

The [isolated benchmark](../../scripts/benchmark_gold_dedup.py) calls Gold's
`lineage_record`. Each pair reads the same two derived CSV files, aligns
fields by header, serializes values, computes SHA-256 and checks lineage
row by row. The source hash and row position stand in for the Silver record.

- **Control.** The control treats every row as new without accessing
  SQLite. This measures the shared work and retains every row.
- **SQLite.** Each repetition creates an empty on-disk database with Gold's original
  `(hash, raw)` key. For every copy, the test checks the retained source hash
  and row against the known positions in the two CSV files.

Timing excludes batch verification, input generation, database setup and
close, and the final SQL count check. The timed loop reads no Parquet files
and publishes no Gold batch. The order of the two runs alternates between
pairs. The OS file cache stays enabled.

**Overlap** means the fraction of each file shared with the other. The end
of the first CSV appears at the start of the second, with columns in reverse
order. With 100,000 inputs and 10% overlap, each file has 50,000 rows and
5,000 are shared. Gold retains 95,000. At 100% it still retains 50,000.

| Inputs | Overlap | Retained | Control (s) | SQLite (s) | Added (s) | Database (MB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 0% | 10,000 | 0.168 | 0.436 | 0.268 | 16.41 |
| 10,000 | 1% | 9,950 | 0.164 | 0.423 | 0.260 | 16.29 |
| 10,000 | 10% | 9,500 | 0.169 | 0.416 | 0.245 | 15.56 |
| 10,000 | 50% | 7,500 | 0.167 | 0.369 | 0.203 | 12.30 |
| 10,000 | 100% | 5,000 | 0.165 | 0.328 | 0.160 | 8.18 |
| 100,000 | 0% | 100,000 | 1.626 | 6.147 | 4.521 | 163.75 |
| 100,000 | 1% | 99,500 | 1.640 | 6.271 | 4.631 | 162.85 |
| 100,000 | 10% | 95,000 | 1.643 | 6.054 | 4.411 | 155.43 |
| 100,000 | 50% | 75,000 | 1.662 | 5.609 | 3.947 | 122.79 |
| 100,000 | 100% | 50,000 | 1.648 | 4.924 | 3.277 | 81.82 |
| 500,000 | 0% | 500,000 | 8.221 | 34.764 | 26.546 | 818.36 |

Times are medians of three pairs in seconds. Added time is the median of the
paired differences (SQLite minus control), which can differ from subtracting
the two medians. It includes lookups for the retained source of each copy.
Logical database size in decimal MB comes from `page_count × page_size`
before closing SQLite. These timings cover only the isolated loop.

With no overlap, added time per row rose from 26.8 µs at 10,000 inputs to
53.1 µs at 500,000. The control stayed between 16.3 and 16.8 µs per row
across the three sizes. This points to indexing as the main contributor to
the increase per row. These measurements cannot isolate the effect of the OS
cache or predict a speedup for the full year.

As an independent check, we ran the complete pipeline on three 1,000-row
samples with 0%, 10% and 100% overlap. Gold retained 1,000, 950 and 500 rows.
The source file and position of the retained copy matched the expected
result for every row.

**Reproduction.** Run the commands from the project root after `uv sync --locked`.
The first uses three synthetic fields for a smoke test. The other two use
the 110 Bronze columns of the local annual batch. The script verifies the
batch and its Bronze inputs, requires at least two distinct sources and
rejects batches with quarantined rows or excluded copies to keep the overlap
known. It assigns sources alternately by hash order and interleaves rows
within each group. Sampling is deterministic.

```powershell
uv run --locked python scripts/benchmark_gold_dedup.py --synthetic --output data/gold-dedup/demo

$id = "aa59b240dd85dd87f5e4fa33be742d5d8279f1a76195de083c48beff53364f0d"
$batch = "data/bts-2025/production-01/gold/$id-v2"
uv run --locked python scripts/benchmark_gold_dedup.py --batch $batch --rows 10000 100000 --overlap 0 1 10 50 100 --repeat 3 --output data/gold-dedup/bts-2025-01
uv run --locked python scripts/benchmark_gold_dedup.py --batch $batch --rows 500000 --overlap 0 --repeat 3 --output data/gold-dedup/bts-2025-500k
```

Choose a fresh output directory for each command. `--rows` counts both files
together and must be even. The percentage must yield a whole number of copies.
The script removes temporary CSV files and databases. It keeps `environment.json`
and a `rows-<rows>-overlap-<percent>.json` per completed scenario, including
hashes, medians and individual measurements of wall time, CPU, rows/s,
process I/O, logical database size and retained rows.

#### Option 3 · Compact index with exact confirmation

The `--compact` mode uses a non-unique SQLite index on the hash. The table
stores the first occurrence's source and row number, plus the offset and
length of each record in a temporary file (`rows.bin`). The script writes
each distinct row's canonical UTF-8 JSON once. For each candidate with the
same hash, it reads the corresponding bytes and discards a copy only if
every byte matches. Distinct rows can share a key.

We repeated all 11 scenarios with the same input hashes. Each scenario
alternates method order across three pairs. Savings are the median of
original SQLite time minus compact time within each pair. Timing includes
flushing the auxiliary file buffer. Compact logical storage includes both
the database and that file, excluding SQLite journals. The last column
counts bytes read to confirm candidates, including cached reads. All sizes
use decimal MB.

| Input rows | Overlap | Reference (s) | Compact (s) | Saved (s) | Reference (MB) | Compact (MB) | Reread (MB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 0% | 0.441 | 0.252 | 0.196 | 16.41 | 7.51 | 0.00 |
| 10,000 | 1% | 0.441 | 0.232 | 0.207 | 16.29 | 7.49 | 0.03 |
| 10,000 | 10% | 0.421 | 0.235 | 0.187 | 15.56 | 7.14 | 0.29 |
| 10,000 | 50% | 0.373 | 0.225 | 0.147 | 12.30 | 5.63 | 1.47 |
| 10,000 | 100% | 0.329 | 0.233 | 0.094 | 8.18 | 3.75 | 2.94 |
| 100,000 | 0% | 6.383 | 2.840 | 3.543 | 163.75 | 75.18 | 0.00 |
| 100,000 | 1% | 6.356 | 2.865 | 3.491 | 162.85 | 74.80 | 0.29 |
| 100,000 | 10% | 6.105 | 2.833 | 3.229 | 155.43 | 71.45 | 2.93 |
| 100,000 | 50% | 5.662 | 2.685 | 2.976 | 122.79 | 56.39 | 14.68 |
| 100,000 | 100% | 5.218 | 2.438 | 2.587 | 81.82 | 37.60 | 29.38 |
| 500,000 | 0% | 34.141 | 18.448 | 15.693 | 818.36 | 376.19 | 0.00 |

With **500,000 rows and no overlap**, median time fell by **46.0%** and
logical storage by **54.0%**. The compact method used 82.19 MB in SQLite
and 294.00 MB in the auxiliary file. No confirmation reads were needed
in this scenario. With 100,000 rows and full overlap, the benchmark checked
the complete contents of 50,000 copies.

The retained source and row number matched for every input across all 33
pairs. We also checked lineage against Gold on three 1,000-row samples
with 0%, 10% and 100% overlap. The [tests](../../tests/test_benchmark_gold_dedup.py)
force different candidates to share one key and check that truncated reads
fail. These gains apply to the isolated experiment. Annual runtime with the
compact index is still unknown.

To reproduce, reuse `$batch` from above and choose fresh output directories.
JSON reports include `payload_comparisons`, `payload_read_bytes`, `payload_bytes`
and `storage_bytes`. The script removes the auxiliary file after each run.

```powershell
uv run --locked python scripts/benchmark_gold_dedup.py --compact --batch $batch --rows 10000 100000 --overlap 0 1 10 50 100 --repeat 3 --output data/gold-dedup/compact-2025-01
uv run --locked python scripts/benchmark_gold_dedup.py --compact --batch $batch --rows 500000 --overlap 0 --repeat 3 --output data/gold-dedup/compact-2025-500k
```

#### Option 6 · Date coverage

Identical rows share a `FlightDate`. The `--coverage` mode compares the date
sets of verified Silver sources. It skips the global index only when those
sets are disjoint and neither the manifests nor the `is_exact_duplicate`
flags indicate internal copies. Each row then retains its own source and
position without serialization, per-row hashing or SQLite.

A single shared date, an internal duplicate flag or incomplete date or flag
data triggers Gold's full exact comparison for the entire batch. A shared date
alone never removes a row. Integrity or provenance failures stop the test.
The benchmark requires a reference batch of distinct accepted rows so it
can control which copies it introduces into the samples.

**Annual coverage.** Across three reads of the date, duplicate and source
columns for 7,001,619 records in 2025 per run, median check times were
**0.425 s** and **0.417 s**. None of the 66 source pairs shared any of the 365 dates, and
no source flagged internal copies. We independently checked that existing
Gold facts and lineage preserve the values, source and position of every
Silver row. The annual timing covers only the decision after file verification.
The [annual validation](#annual-validation-of-configuration-c) covers the full pipeline.

**Isolated comparison.** We repeated the 11 scenarios with the same CSVs
as before. We built and verified Silver for each pair of CSVs before timing.
Both times include reading CSVs, checking lineage and setting up the database
when needed. The check column shows the median portion of the alternative's time spent
choosing a path, in milliseconds. The last column gives the median of three
paired differences in seconds (reference minus alternative). Negative values
indicate a slowdown.

| Input rows | Overlap | Path | Check (ms) | Reference (s) | Alternative (s) | Saved (s) |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 10,000 | 0% | No index | 3.18 | 0.455 | 0.061 | 0.394 |
| 10,000 | 1% | SQLite | 3.57 | 0.459 | 0.468 | 0.011 |
| 10,000 | 10% | SQLite | 3.06 | 0.451 | 0.452 | -0.001 |
| 10,000 | 50% | SQLite | 2.75 | 0.397 | 0.394 | 0.002 |
| 10,000 | 100% | SQLite | 3.15 | 0.348 | 0.351 | -0.003 |
| 100,000 | 0% | No index | 12.10 | 6.556 | 0.594 | 5.991 |
| 100,000 | 1% | SQLite | 14.05 | 6.613 | 6.776 | -0.321 |
| 100,000 | 10% | SQLite | 10.73 | 6.418 | 6.325 | 0.096 |
| 100,000 | 50% | SQLite | 11.56 | 5.892 | 6.144 | -0.148 |
| 100,000 | 100% | SQLite | 10.49 | 5.135 | 5.114 | 0.024 |
| 500,000 | 0% | No index | 40.40 | 37.550 | 2.859 | 34.691 |

With 500,000 inputs and no overlap, median time fell by **92.4%** and the
experiment avoided 818.36 MB of global index storage. CSV and Silver storage
is still required. In all eight scenarios with copies, SQLite processed
every row and time differences went in both directions. Retained source
and row numbers matched in all 33 pairs. The [tests](../../tests/test_benchmark_gold_dedup.py)
also cover shared dates without copies and internal copies in sources
with disjoint dates.

To reproduce, use the `$batch` defined above and fresh directories. See
`batch-coverage.json` for batch coverage and each alternative trial's
`coverage.decision` and `coverage_seconds` for the decision and its cost.

```powershell
uv run --locked python scripts/benchmark_gold_dedup.py --coverage --batch $batch --rows 10000 100000 --overlap 0 1 10 50 100 --repeat 3 --output data/gold-dedup/coverage-2025-01
uv run --locked python scripts/benchmark_gold_dedup.py --coverage --batch $batch --rows 500000 --overlap 0 --repeat 3 --output data/gold-dedup/coverage-2025-500k
```

#### Comparing the three configurations

The [combined benchmark](../../scripts/benchmark_gold_combined.py) measures the
same CSV scan and lineage checks with three strategies.

- **A** uses original SQLite for every row.
- **B** checks date coverage and uses original SQLite when rows need comparison.
- **C** runs the same check and uses the compact index with exact confirmation
  when comparison is necessary.

We reused the 11 isolated scenarios and verified the CSV hashes. Each scenario
ran in A/B/C, B/C/A and C/A/B order. The table shows medians of three runs
per configuration. The last two columns follow A/B/C order in decimal MB.

| Input rows | Overlap | A (s) | B (s) | C (s) | Peak RSS (MB) | Temporary files (MB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 0% | 0.463 | 0.064 | 0.063 | 100.6 / 102.4 / 102.5 | 16.4 / 0.0 / 0.0 |
| 10,000 | 1% | 0.460 | 0.468 | 0.263 | 100.6 / 106.0 / 105.8 | 16.3 / 16.3 / 7.5 |
| 10,000 | 10% | 0.452 | 0.505 | 0.275 | 100.6 / 106.2 / 105.1 | 15.6 / 15.6 / 7.2 |
| 10,000 | 50% | 0.404 | 0.416 | 0.276 | 100.4 / 106.2 / 104.6 | 12.3 / 12.3 / 5.6 |
| 10,000 | 100% | 0.351 | 0.365 | 0.266 | 100.4 / 106.0 / 104.1 | 8.2 / 8.2 / 3.8 |
| 100,000 | 0% | 6.616 | 0.586 | 0.581 | 100.5 / 118.2 / 118.5 | 163.8 / 0.0 / 0.0 |
| 100,000 | 1% | 6.571 | 6.614 | 3.473 | 100.9 / 120.4 / 121.3 | 162.9 / 162.9 / 74.8 |
| 100,000 | 10% | 6.562 | 6.810 | 3.218 | 100.6 / 121.2 / 121.3 | 155.4 / 155.4 / 71.5 |
| 100,000 | 50% | 5.985 | 5.937 | 2.924 | 100.4 / 121.3 / 121.0 | 122.8 / 122.8 / 56.4 |
| 100,000 | 100% | 5.339 | 5.194 | 2.643 | 100.6 / 121.0 / 121.2 | 81.8 / 81.8 / 37.6 |
| 500,000 | 0% | 37.197 | 2.950 | 2.934 | 100.6 / 134.7 / 141.5 | 818.4 / 0.0 / 0.0 |

**With copies**, C took less time than B in 24 of 24 paired comparisons.
Across the eight scenarios, median time fell by **27.0% to 52.7%** and temporary
storage by 54.0% to 54.2%. **Without shared dates**, B and C followed the same
path without an index. With 500,000 inputs, date coverage accounted for
the **92.1%** reduction from A to C. Peak RSS for C was 40.9 MB higher
than for A in this sample.

Each measurement uses a fresh process. Timing includes choosing a path and
setting up an index when needed. It excludes process startup, input preparation
and verification, and Gold publication. Peak RSS covers the entire process,
including its libraries. Temporary storage sums logical SQLite pages, active
database side files and values stored by the compact index before closing.
It excludes the CSVs and Silver inputs shared by all three options. This
measurement does not represent peak disk usage.

All 99 runs checked the retained source and position for each row. On independent
samples, [tests](../../tests/test_benchmark_gold_dedup.py) used the Gold writer
to compare facts, lineage, quarantine, per-source counts, quality reports and
monthly summaries. Three BTS samples of 1,000 inputs with 0%, 10% and 100%
overlap also matched on overall totals and queries by carrier and route.
These results motivated the full pipeline test of C, including Parquet reads
and writes and contract checks.

Reuse the `$batch` defined above with fresh directories. Each scenario JSON
includes individual measurements, medians and median paired differences.

```powershell
uv run --locked python -m scripts.benchmark_gold_combined --batch $batch --rows 10000 100000 --overlap 0 1 10 50 100 --repeat 3 --output data/gold-dedup/combined-2025-01
uv run --locked python -m scripts.benchmark_gold_combined --batch $batch --rows 500000 --overlap 0 --repeat 3 --output data/gold-dedup/combined-2025-500k
```

#### Option 7 · Incremental Gold

The [experiment](../../scripts/benchmark_gold_incremental.py) compares two
ways to build the same monthly Parquet files from verified sources. A full
rebuild writes every month. An update creates a new selection referencing
unchanged partitions and writes only months whose source sets changed.
The 19.21 s annual replay measured a different case where the file selection
stayed identical.

| Scenario | Inputs rebuilt (full → incremental) | Full (s) | Incremental (s) | Reduction | New Parquet files (MB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Adding December | 7,001,619 → 582,304 | 16.905 | 1.403 | 91.7% | 1,275.56 → 106.66 |
| Late January source (sample) | 13,000 → 2,000 | 0.413 | 0.168 | 59.4% | 2.52 → 0.28 |

**December.** The January–November base contained 6,419,315 rows and took
15.506 s to build once. The update reused all 11 partitions. Both methods use
Arrow to build facts and lineage for a month with a single verified source,
no internal copies and no quarantine. Each source must have accepted rows in
exactly one calendar month, determined by `FlightDate`. The script rejects
sources spanning multiple months.

**Late source.** The initial sample contains 1,000 rows per month. Two January
files share 500 rows with columns in reverse order. The file with the lower
SHA-256 arrives last. Rebuilding January with Gold's exact deduplication
changed the retained source of all 500 copies to the new file. Of 13,000 rows,
12,500 were retained. The previous selection stayed intact. Months with
internal copies or quarantine also use exact processing. The
[tests](../../tests/test_benchmark_gold_incremental.py) cover these cases
and unexpected changes to earlier files.

**Measurement scope.** Times are medians of three pairs in alternating order.
They include partition construction and hashing new Parquet files. Decimal
MB count newly written files only. Initial verification, the base build and
final checks fall outside the timer. We checked the first rebuild against
reference Gold across every column of facts, lineage and quarantine, plus
per-source counts. All subsequent runs matched its Parquet hashes. We also
checked base hashes before and after. The selection lives in memory and
the files are temporary. Timing excludes publishing production Gold, adapting
queries or consolidating partitions into the three files of the current contract.

Run from the repository root with the same `$batch` above and a fresh directory.
The script keeps `environment.json`, `december.json` and `late.json`, including
times and volumes per pair.

```powershell
uv run --locked python -m scripts.benchmark_gold_incremental --batch $batch --repeat 3 --sample-rows 1000 --output data/gold-incremental/bts-2025-01
```

### Queries and coverage

The audit took 14.07 s. Opening the verified analytical session took 1.12 s.
The table covers five queries per grouping in the same Python session,
in the order shown. Timings include quantile calculation and result row
construction. Serialization, networking and HTTP calls are outside the timer.

| Grouping | Groups | Median | Minimum–maximum |
| --- | ---: | ---: | ---: |
| Overall | 1 | 5.45 s | 4.53–6.70 s |
| Month | 12 | 9.38 s | 8.26–10.53 s |
| Airline | 14 | 11.99 s | 10.85–12.63 s |
| Directed route | 6,938 | 12.54 s | 12.35–13.30 s |

All 365 days had records. The audit found zero unknown airport IDs, quarantined
rows, repeated candidate keys or excluded exact copies. A separate DuckDB
check on the original CSVs reproduced the record, cancellation and diversion
counts and the numerators and denominators of both delay rates for each month.

| Measure | Events | Denominator | Rate |
| --- | ---: | ---: | ---: |
| Departure delay | 1,499,155 | 6,898,743 | 21.73% |
| Arrival delay | 1,534,638 | 6,879,484 | 22.31% |
| Cancellation | 102,876 | 7,001,619 | 1.47% |
| Diversion | 19,258 | 7,001,619 | 0.28% |

Of the cancelled flights, 4,285 had a recorded departure delay. They counted
toward the cancellation rate and stayed outside both delay rates. In September,
one flight with neither cancellation nor diversion lacked an arrival delay
measurement. It stayed in the batch and outside the arrival delay denominator.

## Silver diagnostics

[Silver v7](../../src/aeroflow/validation/silver.py) took **784.81 s** in the
integrated run, or **8,921 rows/s**. Verifying all 12 existing batches on
replay took 2.81 s. Fresh builds ranged from 111.07 to 113.59 µs per row
across the 12 months. July took the longest (70.68 s) and had the most
records (631,428). Its cost per row was close to the annual average of 112.09 µs.

Each source has two independent checks in `duplicates.sqlite3`. The `seen`
table takes the SHA-256 digest of the original JSON-encoded row (32 bytes).
The `candidate_keys` table takes the hexadecimal digest of the normalized key
(64 characters) when all six fields are available. Every row in 2025 was
eligible. This produced **14,003,238 insert attempts** with no repeats.
Silver flags occurrences and keeps the rows. Even a quarantined row can
have a complete key.

### What we measured in July

The annual monitor captured 2,847 of 3,008 samples from `aeroflow.validation`
in the two insert calls. The 94.65% figure describes sample frequency.
Scheduling of the monitoring thread can favor native calls.

The [isolated benchmark](../../scripts/benchmark_silver.py) rebuilt July in
two temporary directories. The direct call took **64.32 s** and the run
with `cProfile` took 89.09 s. Both reproduced the reference manifest except
for the timestamp, including checksums for accepted and quarantined Parquet
files. The direct call excludes annual orchestration. Under the profiler,
SQLite calls from `_build_batch` took 24.90 s, `validate_row` took 30.76 s
and `flush` took 2.80 s cumulatively. Instrumentation especially affects
functions with many nested calls.

We timed preparation again without the profiler. Per-row timers exclude
CSV and Parquet reads and include clock overhead. Reconstructed candidate
keys matched the published values.

| Operation | Median of 3 passes |
| --- | ---: |
| [Validation and normalization](../../src/aeroflow/validation/silver_schema.py) | 10.63 s |
| Original row JSON and digest | 5.84 s |
| Candidate key construction and digest | 3.54 s |
| Mapping column names to values | 3.04 s |

### Index costs

We reused the same keys in memory in CSV order, rotating the four scenarios
each round. Each scenario opened a fresh database using Silver's column types
and statements. We checked every active repeat flag against published values.
Timing excluded preparation, table creation and closing the connection.

On SQLite 3.50.4 the schema created a table and an automatic primary key
index for each check. The database used 4,096-byte pages and
`cache_size = -2000`. Logical size below is page count times page size
before closing the connection.

| Medians of 4 rounds | Time | Process reads | Process writes | Logical database |
| --- | ---: | ---: | ---: | ---: |
| Control without inserts | 0.06 s | 0 GB | 0 GB | 0 MB |
| Exact row only | 7.34 s | 2.43 GB | 2.43 GB | 54.53 MB |
| Candidate key only | 9.18 s | 3.76 GB | 3.14 GB | 99.07 MB |
| Both | 18.49 s | 7.80 GB | 6.28 GB | 153.60 MB |

The median paired difference between both indexes and the control was
**18.43 s**. With both enabled, consecutive blocks of 100,000 rows took
1.82, 2.73, 2.98, 3.15, 3.32 and 3.36 s at the median. This comparison
excludes the final 31,428 rows. Database growth and cache contention could
explain the slowdown. Process I/O counters include cached operations and
cannot directly measure physical SSD traffic. The standalone July build
read 8.77 GB and wrote 6.33 GB. The similar write volume in the isolated
index run supports investigating SQLite first.

### Diagnostic limits

The profiler recorded 6,314,280 calls to `_number` in July. The
[Silver experiments](#silver-experiments) evaluate conversions, indexing,
serialization and parallel processing by source.

The isolated timings cannot be added or projected to a full year. July
contains no rejections or duplicates. The [tests](../../tests/test_benchmark_silver.py)
cover copies, shared keys across distinct records, quarantine with and
without a key, invalid width and mismatched flags. Any optimization must
preserve these distinctions, rejection reasons and row positions.

To reproduce after the [annual run](#how-to-reproduce-this-run), use a new
directory. `profile.json` and `standalone.json` record the rebuilds.
`preparation.json` and `indexes.json` contain rounds and medians. The diagnostic
keeps keys in memory only for the duration of the benchmark.

```powershell
$id = "8e1889b42eb9a78bad273d7bb415305e4fe86af4d154fe40203484c402081eb5"
uv run --locked python -m scripts.benchmark_silver --source "data/bts-2025/production-01/bronze/$id.raw" --output data/bts-2025/silver-july-01 --profile --prepare-repeat 3 --repeat 4
uv run --locked python -c "import pstats; pstats.Stats('data/bts-2025/silver-july-01/silver.prof').strip_dirs().sort_stats('cumulative').print_stats(30)"
```

## Silver experiments

We measured build time per source and tested processing independent months
in parallel. [Silver v7](../../src/aeroflow/validation/silver.py) remains
the reference. All experiments live in `scripts/`.

### Equivalence criteria

- Reproduce both repeat flags in CSV order. An incomplete candidate key
  keeps its null repeat flag.
- Require all six counts and matching SHA-256 checksums for both
  `silver.parquet` and `quarantine.parquet`. This checks ordering, reasons,
  keys, provenance and row groups. We used the default batch size of 10,000.
- Use independent temporary directories and refuse existing results
  directories. A failure stops the trial before the summary.
- Measure indexing separately from Parquet builds. Percentages compare
  medians within the same experiment.

### Cache and in-memory sets

The [index benchmark](../../scripts/benchmark_silver_indexes.py) replayed
631,428 pairs of July keys in four rounds with rotating order. Each case
started in a fresh process. Timing includes reading 61.88 MB of temporary
keys and checking the flags. It excludes preparing the keys and opening and
closing the database. Option 3 changed only the cache. Option 5 kept two
Python sets per source.

| Strategy | Wall time | CPU | Peak RSS | Reads | Writes | Temporary index files |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default SQLite | 19.132 s | 18.83 s | 112.93 MB | 7,864 MB | 6,278 MB | 153.57 MB |
| 32 MiB cache | 7.858 s | 7.82 s | 151.36 MB | 1,555 MB | 1,617 MB | 152.66 MB |
| 128 MiB cache | 3.843 s | 3.83 s | 275.07 MB | 62 MB | 37 MB | 78.60 MB |
| Two sets | 0.666 s | 0.66 s | 314.99 MB | 62 MB | 0 MB | 0 MB |

The 128 MiB cache reduced time by **79.91%**. Sets reduced time by
**96.52%** and increased peak memory by about 202 MB over the default.
Temporary storage includes the database and side files before closing,
excluding the shared key file. Observed size depends on how many pages
have left the cache. I/O counters describe the process.

### Conversions, serialization and PyArrow

The [second experiment](../../scripts/benchmark_silver_variants.py) rebuilt
both Parquet files from the first 50,000 July records in three rounds with
rotating order. We wrote the sample as a new CSV with its own reference.
Times include starting and stopping the worker. All scenarios use the same
experimental writer and blocks of 10,000 records.

| Mode | Change | Wall time | CPU | Peak RSS |
| --- | --- | ---: | ---: | ---: |
| `default` | Default SQLite | 4.440 s | 3.62 s | 220.68 MB |
| `cache128` | 128 MiB cache | 3.707 s | 2.84 s | 227.44 MB |
| `sets` | Two sets | 3.222 s | 2.39 s | 226.26 MB |
| `numeric` | Sets and optimized conversions | 2.640 s | 1.80 s | 222.50 MB |
| `encoder` | Sets and a reused JSON encoder | 3.099 s | 2.28 s | 226.65 MB |
| `arrow` | Conversions with vectorized times and sets | 2.637 s | 1.81 s | 225.40 MB |
| `fast` | Sets, scalar conversions and encoder | 2.533 s | 1.70 s | 222.88 MB |
| `vector` | Sets, Arrow conversions and encoder | 2.554 s | 1.73 s | 225.23 MB |

The [row transformations](../../scripts/silver_variants.py) isolate three
decisions.

- **6 · Conversions.** Handle common time, delay and flag formats, caching
  up to 4,096 values each for times and delays. Send other cases to the v7
  validator. Median time fell 18.05% compared with `sets`.
- **7 · JSON.** Reuse the encoder for rows and candidate keys with the same
  settings. This alone reduced time by 3.80% compared with `sets`.
- **8 · PyArrow.** Convert the four time columns to minutes per block.
  Timing includes building arrays and returning values to Python. Other
  validation still runs per row. The 0.82% gap between `vector` and `fast`
  is small compared with the variation across three rounds.

The scalar combination `fast` reduced median time by **42.95%** compared
with `default`. We selected it for the monthly trial because it was simpler
and performed similarly to the vectorized version.

### Parallel builds by month

Option 9 processed all of July and February, the highest and lowest volume
months of 2025. Each scenario read the same **1,136,312 rows** in one run.
One worker processed both files sequentially. Two workers processed one file
each. Each file had its own output root.

| Implementation | Workers | Wall time | Total CPU | Sum of peak RSS | Reads | Writes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Silver v7 | 1 | 124.65 s | 112.69 s | 154.70 MB | 15.461 GB | 11.246 GB |
| Silver v7 | 2 | 65.96 s | 113.83 s | 302.85 MB | 15.461 GB | 11.246 GB |
| Prototype `fast` | 1 | 39.35 s | 38.41 s | 420.81 MB | 1.643 GB | 0.100 GB |
| Prototype `fast` | 2 | 22.60 s | 39.12 s | 761.31 MB | 1.643 GB | 0.100 GB |

Parallel execution reduced Silver v7 time by **47.08%** and prototype time
by **42.55%**. Wall time includes worker startup and shutdown. CPU and I/O
are summed within tasks. Summed worker memory peaks exclude the coordinator
and may exceed simultaneous peak memory.

Counts and checksums of both Parquet files per month matched across all
scenarios. The reference calls `build_silver`, publishes in an isolated
directory and verifies the batch. The prototype writes temporary Parquet
files and checks counts and hashes, skipping the run journal, manifest and
atomic publication. Comparisons across writers are indicative. No scenario
exercised concurrent access to the shared catalog, Bronze or Gold.

### Decision and limits

We selected `fast` for the [integrated trial](#integrated-silver-trial)
with **one worker** to measure the transformations independently.
Sets grow with distinct keys. For larger inputs or limited RAM, retain the
128 MiB SQLite cache as a comparison option. Evaluate parallelism separately
with a memory budget and tests for failure, recovery, publication and reuse
in the shared catalog.

Neither month contains duplicates or rejected rows. The
[tests](../../tests/test_benchmark_silver.py) cover these cases, including
block boundaries, and compare time conversions for every four-digit string.
The sample and two months cannot predict annual pipeline savings. Parallelism
remains experimental.

### Reproducing the Silver experiments

After the [annual run](#how-to-reproduce-this-run), choose a fresh directory
per command. The first writes `indexes.json`. The others write `round-N.json`
and `summary.json`. Data files and detailed results stay local.

```powershell
$bronze = "data/bts-2025/production-01/bronze"
$july = "$bronze/8e1889b42eb9a78bad273d7bb415305e4fe86af4d154fe40203484c402081eb5.raw"
$feb = "$bronze/fd6b7aa423cfe89be9d8dfa9374ffe23e6d42ea306b710b58313dba0ca0cfa0e.raw"
uv run --locked python -m scripts.benchmark_silver_indexes --source $july --output data/bts-2025/silver-711-indexes --repeat 4
uv run --locked python -m scripts.benchmark_silver_variants --sources $july --rows 50000 --modes default cache128 sets numeric encoder arrow fast vector --repeat 3 --output data/bts-2025/silver-711-prefix
uv run --locked python -m scripts.benchmark_silver_variants --sources $july $feb --modes production fast --workers 1 2 --repeat 1 --output data/bts-2025/silver-711-full
```

## Integrated Silver trial

The 2025 run evaluates options 5, 6 and 7 together in a sequential pipeline
using the same 12 CSV files as the `production-01` reference. Both runs
use Gold configuration C. Timing includes the catalog, integrity checks
and local publication. The audit and queries are timed separately.

### Scope and memory

The [experimental runner](../../scripts/benchmark_silver_year.py) temporarily
replaces `_build_batch` in the benchmark process for the run's Silver directory
only. It restores the function on exit, including on failure. The pipeline
retains locks, run journals, events, catalog integration and reuse. The
experimental writer calls the same progress, manifest verification and
atomic rename mechanisms.

Each source starts with two empty sets. Optimized conversions defer unsupported
cases to the v7 validator. The writer reuses the JSON encoder. Before each
10,000-row block it checks whether the next block would exceed **700,000
rows** for the source or the process RSS has reached **512 MiB**. We selected
limits above the largest month of 631,428 rows and the 420.81 MB measured in
the previous experiment.

If either condition holds, the writer transfers both sets to a temporary
SQLite database using default settings. The remaining rows use that database,
preserving detection of repeats across the transition. The memory threshold
triggers a check between blocks. Memory can exceed it during a block or
during migration.

### Annual results with Gold C

| Measure | Current Silver v7 | Experiment 5 + 6 + 7 |
| --- | ---: | ---: |
| Bronze | 6.57 s | 6.22 s |
| Silver | 784.81 s | 260.96 s |
| Gold | 137.50 s | 134.88 s |
| **Full pipeline** | **929.81 s** | **402.97 s** |
| Pipeline rows per second | 7,530 | 17,375 |
| Process CPU | 919.11 s | 400.81 s |
| Sampled pipeline peak RSS | 407.36 MB | 552.46 MB |
| Process reads | 118.78 GB | 34.26 GB |
| Process writes | 74.05 GB | 5.11 GB |
| Replay with 25 reused stages | 15.61 s | 15.44 s |

Silver time fell **66.75%**. Every month improved, from 65.52% in July
to 67.86% in March. Throughput in this layer rose from 8,921 to 26,830
rows/s. The pipeline saved **8 min 47 s** (56.66%) on the fresh build.
Silver still accounts for 64.76% of total time. The 93.10% drop in writes
refers to process counters, which include cached operations.

**Memory.** Sampled peak RSS rose by 145.10 MB to **526.87 MiB**.
None of the 12 files triggered migration to SQLite. The highest RSS observed
by Silver at block boundaries and after writing was **367.85 MiB** in July.
The monitor samples the whole process every 250 ms and saves the maximum
without its time or stage. We cannot attribute this peak to a specific
layer. These results do not guarantee operation within 512 MiB.

### Equivalence and recovery

The [independent comparison](../../scripts/compare_silver_years.py) verified
the 12 Bronze sources, Silver manifests (except creation time), checksums
for all 24 Silver Parquet files and the three Gold Parquet files. The Gold v2
batch, audit, overall summary and results for 12 months, 14 carriers and
6,938 routes matched. Both runs retained 7,001,619 rows. We checked persisted
catalog stages and Silver journal records on the fresh build and replay.

[Failure tests](../../tests/test_benchmark_silver.py) force migration by
row count and RSS, including duplicates and quarantine. They cover a Bronze
change, a write failure after migration and process termination before and
after publication. [Annual tests](../../tests/test_benchmark_year.py) cover
a leap year and altered manifest, journal and catalog records.

### Adoption decision

This run qualified options 5, 6 and 7 for further testing. Each version
ran once in the same environment at different times. No monthly source
triggered migration. The [scale tests](#memory-scale-and-parallelism)
measure this cost separately and evaluate parallel execution.

To reproduce, keep the [annual reference](#how-to-reproduce-this-run)
in `production-01` and use a fresh directory for the experiment.
`silver-experiment.json` records limits, counts and decisions per source.
The comparator writes `comparison.json` after verifying equivalence.

```powershell
uv run --locked python -m scripts.benchmark_silver_year --inputs data/bts-2025 --output data/bts-2025/silver-712-01 --year 2025 --repeat 5
uv run --locked python -m scripts.compare_silver_years --reference data/bts-2025/production-01 --candidate data/bts-2025/silver-712-01 --output data/bts-2025/silver-712-01/comparison.json
```

## Memory, scale and parallelism

### Beyond 700,000 rows

The [scale test](../../scripts/benchmark_silver_scale.py) combined real 2025
records in month order with one header and three controls at the end of
each file. Each size ran once in a fresh process. Silver timings exclude
CSV assembly, Bronze and independent verification.

| Rows including controls | Silver | Peak Silver RSS | Index migration | Temporary SQLite |
| ---: | ---: | ---: | ---: | ---: |
| 1,000,000 | 65.37 s | 400.03 MiB | 15.96 s | 243.25 MB |
| 2,000,000 | 159.70 s | 403.07 MiB | 16.66 s | 486.33 MB |
| 5,000,000 | 427.79 s | 401.18 MiB | 16.39 s | 1,223.18 MB |

Both sets migrated after 700,000 rows in all three cases, before reaching
512 MiB. Silver timings include migration. SQLite size covers the main
file just before closing it. Peak build RSS changed little while throughput
fell from 15.3k to 11.7k rows/s. For large files, allow additional space
for CSV, Bronze, Parquet, journals and concurrent writes.

We checked monthly Parquet fields in blocks, the new source identity and
row numbers. After migration, a copy of the first row raised both flags,
a change to `Tail_Number` repeated only the candidate key, and a two-column
row went to quarantine. Replay reused the output. It followed independent
verification in the same process. At five million rows, replay RSS reached
836.11 MiB including memory retained after verification. The 401.18 MiB
peak describes only the Silver build.

We repeated the million-row file with a **320 MiB** trigger. RSS triggered
migration after 460,000 rows. Copying took 9.52 s, peak RSS reached
325.72 MiB and Silver took 78.09 s. The source and both output checksums
matched the first trial. Earlier migration saved 74.31 MiB of peak RSS
at a cost of 12.72 s in this comparison. Checking between blocks allows
memory to exceed the trigger.

### Worker selection

The [experimental runner](../../scripts/benchmark_parallel_silver.py)
read the first 50,000 rows of each month. Silver v7 built the reference.
Each configuration processed the same 600,000 records four times in new
directories. Execution order rotated one place each round. Timings include
worker startup, coordinator checks, ordered publication and shutdown.
Outside the timer, we compared counts and checksums of both Parquet
files per source against the reference.

The **2 GiB** Silver budget is a planning assumption. We reserved 256 MiB
for the coordinator and 512 MiB per worker, with a 448 MiB trigger and
64 MiB of nominal headroom per worker. Both the reservation and the
highest measured peak had to fit. We selected the fewest workers within
5% of the best eligible median. The operating system did not enforce
these limits.

| Workers | Median | Highest combined peak | Reservation including coordinator |
| ---: | ---: | ---: | ---: |
| 1 | 24.25 s | 357.08 MiB | 768 MiB |
| 2 | 18.81 s | 567.87 MiB | 1,280 MiB |
| **3** | **12.16 s** | **781.32 MiB** | **1,792 MiB** |
| 4 | 10.15 s | 979.59 MiB | 2,304 MiB |

Four workers were fastest on the sample. Their full-month reservation
exceeded the budget. We selected **three** for annual validation. All 16
measurements preserved Silver v7 results. The first row includes one worker
running separately from the coordinator.

### Concurrency and recovery

The coordinator completes Bronze, schedules one task per distinct source
and publishes Silver in input order. Workers write to private directories
by digest with their own locks and journals. The coordinator checks Bronze,
manifests and counts, renames each completed directory and records publication
in the shared journal. Gold starts after workers exit. Only the coordinator
writes to the catalog. Full replay skips worker startup.

[Recovery tests](../../tests/test_benchmark_year.py) cover contention for
the coordinator lock, failure before the second Silver publication and
abrupt exit after Gold publication before the catalog transaction. The first
failure reuses the first published Silver output and the second verified
private output. In the second case, the next run marks its predecessor as
interrupted and reuses all five stages for two sources. Both scenarios end
with a single registered batch.

Only this runner takes the coordinator lock. Keep the run directory private.
An interruption may leave private results until recovery. The catalog tracks
ordered publication. It does not yet show live block progress across workers.

The [sampler](../../scripts/benchmark_memory.py) measures resident memory
at phase boundaries and approximately every 100 ms. Silver sums the
coordinator and its live descendants at each sample. Shared pages can
count more than once and short spikes may be missed. Bronze and Gold
run in the coordinator. Peaks include memory already resident at entry.
The earlier sequential peak of 526.87 MiB covers a single process sampled
every 250 ms across the whole pipeline.

### Twelve months with three workers

| Phase | Fresh build | Peak RSS | Replay | Replay peak RSS |
| --- | ---: | ---: | ---: | ---: |
| Bronze | 9.20 s | 110.12 MiB | 9.61 s | 237.94 MiB |
| Silver | 128.06 s | 1,186.84 MiB | 3.35 s | 237.07 MiB |
| Gold | 143.30 s | 387.63 MiB | 3.45 s | 293.00 MiB |
| Pipeline including catalog registration | **280.71 s** | **1,186.84 MiB** | **16.45 s** | **293.00 MiB** |

The fresh build saved **122.26 s (30.34%)** against the 402.97 s sequential
experiment with options 5, 6 and 7. The reduction was **69.81%** against the
929.81 s production reference with Gold C. Gold now accounted for **51.05%**
of runtime. Replay reused all 25 stages and took about a second longer than
the previous 15.44 s. These times exclude the audit and queries.

The pipeline peak in the table is the largest sample across the three phases.
In `memory-fresh.json` and `memory-replay.json`, Silver duration includes
the entire worker lifecycle. The earlier 260.96 s summed sequential stages.
The catalog now measures coordinator wait, verification and publication.
CPU and I/O counters in `fresh.json` also cover only the coordinator.
`silver-experiment.json` records work by source. A worker handles several
months and its lifetime peak carries over between tasks.

Each worker built four months without migrating to SQLite. The highest
individual worker peak was 404.40 MiB. Validation checked 12 sources, 12
Silver manifests (except creation time), checksums of 24 Silver and three
Gold Parquet files, batch identity, Silver journals and catalog integrity.
The audit covered all 365 days and all 7,001,619 records were retained.
The overall summary, 12 months, 14 carriers and 6,938 routes matched the
sequential run across all fields.

### Query memory after the build

The [query benchmark](../../scripts/benchmark_memory.py) opened the Gold
batch in a new process and ran five queries per grouping in the same session.
We measured this phase again because automated tests overlapped part of the
annual query run. The build, replay and audit had already finished.
The timings below come from `memory-queries.json`.

The session took **144.24 s** and peaked at **4,118.41 MiB (4.02 GiB)**.
Median times were 3.83 s overall, 6.24 s by month, 8.15 s by carrier and
10.79 s by route. Each query returns every group for that dimension.
The order was fixed and the peak covers the entire session. Attributing
memory to individual dimensions would require separate measurements.
The 2 GiB budget covers Silver alone. Capacity planning for the full
application should also investigate memory use in long analytical sessions.

### Decision for future implementation

Keep **5, 6 and 7** together as candidates with automatic SQLite migration.
Prioritize sequential integration to preserve a single publication path.
Treat parallel processing as a separate option. Three workers were a good
fit for independent files on this machine. A single large CSV still uses
one worker.

Annual results come from one run per configuration at different times.
We did not process multiple five-million-row files concurrently or enforce a
physical memory limit. Before enabling concurrency outside the experiment,
size reservations against available RAM and disk, define recovery for orphaned
directories and integrate worker progress into observability. Parallelism
remains experimental.

### Reproducing the scale tests

Use both previous references and fresh output directories. The annual
command below reproduces the selection on this machine. Check
`sweep-713-01/summary.json` for the worker count on another host.
Scale and sample scratch files are removed at the end. Measurements and
the annual run remain under `data/bts-2025/`.

```powershell
uv run --locked python -m scripts.benchmark_silver_scale --reference data/bts-2025/production-01 --output data/bts-2025/scale-713-01
uv run --locked python -m scripts.benchmark_silver_scale --reference data/bts-2025/production-01 --output data/bts-2025/scale-713-rss-01 --rows 1000000 --rss-mib 320
uv run --locked python -m scripts.benchmark_parallel_silver sweep --reference data/bts-2025/production-01 --rows 50000 --repeat 4 --output data/bts-2025/sweep-713-01
uv run --locked python -m scripts.benchmark_parallel_silver annual --inputs data/bts-2025 --year 2025 --repeat 5 --workers 3 --output data/bts-2025/parallel-713-01
uv run --locked python -m scripts.compare_silver_years --reference data/bts-2025/silver-712-01 --candidate data/bts-2025/parallel-713-01 --output data/bts-2025/parallel-713-01/comparison.json
$batch = (Get-Content data/bts-2025/parallel-713-01/comparison.json -Raw | ConvertFrom-Json).batch_id
uv run --locked python -m scripts.benchmark_memory --batch "data/bts-2025/parallel-713-01/gold/${batch}-v2" --repeat 5 --output data/bts-2025/parallel-713-01/memory-queries.json
```

## Final query diagnosis

### One pass, three alternatives

The [isolated benchmark](../../scripts/benchmark_query_options.py) ran one
query per dimension and configuration in 16 fresh processes, one at a time.
Configuration order rotated by dimension. The `parallel-713-01` batch has
the same Gold Parquet files as the original reference. We compared checksums
of all serialized rows with fields sorted by name. Results matched for all
four dimensions.

| Grouping | Current query | Current session peak | Unique-key query | Unique-key session peak |
| --- | ---: | ---: | ---: | ---: |
| Overall | 3.09 s | 2,957 MiB | 1.02 s | 1,527 MiB |
| Month | 3.44 s | 3,138 MiB | 0.88 s | 1,473 MiB |
| Carrier | 3.42 s | 3,236 MiB | 0.82 s | 1,432 MiB |
| Route | 3.75 s | 3,359 MiB | 0.95 s | 1,670 MiB |

The table above times each query after session setup. Below, the time sums
four sessions including file verification, connection setup, query execution
with DuckDB profiling and shutdown. Peak RSS is the largest sample across
the four sessions. Temporary storage comes from the DuckDB profile.

| Configuration | Four sessions | Peak RSS | Peak temporary storage |
| --- | ---: | ---: | ---: |
| Current | 17.89 s | 3,359 MiB | 0 MiB |
| Two threads | 23.06 s | 3,627 MiB | 0 MiB |
| DuckDB memory limit of 1 GB | 27.38 s | 2,343 MiB | 3,279 MiB |
| **Uniqueness check** | **10.12 s** | **1,670 MiB** | **0 MiB** |

### Why the check worked

The [lineage view](../../src/aeroflow/gold/lineage.py) computes
`row_number()` by candidate key, ordering by retention, source and row.
The `WINDOW` operator had the highest cumulative time in all four current
profiles. Operator totals include concurrent work across threads. These
profiles cannot attribute all RSS to one operator or establish a leak.

Before filtering, the candidate checks the full lineage for any group with
more than one row. This took 0.59–0.71 s per connection. When each group has
at most one row, every position is 1. The connection then uses a view with
that constant and the plan skips `WINDOW`. Any repetition, including two
null keys, keeps the original calculation for the entire batch. The check
never removes rows. Its decision lasts for the connection and assumes an
immutable batch during the session. Batches with repeated keys pay for the
additional check.

We selected the uniqueness check for the candidate. Limiting DuckDB memory
caused temporary writes and process RSS still exceeded 1 GB. Two threads
increased elapsed time and the largest peak. The investigation ended with
these three alternatives.

## Sequential candidate validation

The [isolated runner](../../scripts/benchmark_candidate.py) uses Gold C
and reuses the [experimental Silver writer](../../scripts/benchmark_silver_year.py).
Options 5, 6 and 7 combine in-memory sets, conversions that fall back to
v7 rules and JSON encoder reuse. Before each block, the writer migrates to
SQLite if the next block would exceed 700,000 rows or process RSS reaches
512 MiB. The scale tests above exercise both triggers. The candidate
processes files sequentially.

The temporary analytical configuration applies only to this run's Gold
directory. This trial preceded production integration. The benchmark, profiler
and comparator share the same grouping list. The original reference uses
the unmodified analytical calculation.

### 2025 annual results

| Metric | Original A | Production with Gold C | Sequential candidate |
| --- | ---: | ---: | ---: |
| Fresh build | 9,136.09 s | 929.81 s | **421.30 s** |
| Bronze | 5.98 s | 6.57 s | 6.06 s |
| Silver | 752.08 s | 784.81 s | 271.70 s |
| Gold | 8,377.06 s | 137.50 s | 142.68 s |
| Process CPU | 1,653.56 s | 919.11 s | 419.56 s |
| Peak build RSS | 325.76 MiB | 388.48 MiB | 523.31 MiB |
| Process reads | 328.22 GB | 118.78 GB | 34.26 GB |
| Process writes | 172.59 GB | 74.05 GB | 5.11 GB |
| Replay | 19.21 s | 15.61 s | 15.94 s |
| Subsequent audit | 14.07 s | 13.51 s | 4.83 s |

The build processed **16,619 rows/s**. It met the targets of at most
600 s and a reduction over 90% against A. Runtime fell **95.39%** against A
and **54.69%** against production with Gold C. Peak build RSS increased.
The run took 4.55% longer than the previous 402.97 s sequential trial.
Each configuration ran once at a different time. The analytical shortcut
takes effect after the build.

The build includes registration and publication. Replay, audit and queries
are timed separately. Build RSS is sampled every 250 ms. Process I/O
counters may include cached data. The candidate directory used about
5.10 GB excluding external CSVs. No month triggered SQLite migration.

### Analytical session

Five queries per grouping in a single session took **21.01 s**. Median
times were 1.05 s overall, 0.90 s by month, 0.87 s by carrier and 1.01 s
by route. Peak RSS sampled every 100 ms was **1,799.95 MiB**. Compared
with the previous 144.24 s and 4,118.41 MiB session, elapsed time fell
85.44% and peak RSS fell 56.30%. The earlier session used a fresh process.
The candidate reused the process after the audit. The isolated comparison
above controls this difference more closely.

### Integrity and interfaces

The comparator checked 12 Bronze sources, 12 Silver manifests (except
creation time), checksums of 24 Silver and three Gold Parquet files, batch
identity, the 365-day audit, catalog and Silver journals. All 7,001,619
records were retained. Replay reused 25 of 25 stages. Python compared
6,965 results field by field, covering 12 months, 14 carriers, 6,938 routes
and the overall summary.

The CLI ran `report --group-by month` through the Python entry point.
The FastAPI test client called `GET /api/v1/delays?group_by=month` on the
published batch. Both responses matched all 12 monthly audit results.
The annual build ran once in Python. Interface checks exclude network latency.

The candidate met the performance and equivalence criteria in this environment.
The sequential implementation was then adopted. After integration we rebuilt
the largest month (631,428 rows) with the production writer and matched the
validated Silver manifest excluding creation time and both Parquet hashes.
We checked the existing annual batch via Python, CLI and the API test client.
The timing above belongs to the validated trial. Parallelism stays experimental.

### Reproducing the validation

We used the historical `annual-01` reference and the `parallel-713-01` batch
for profiling. A complete local reference with the same data and environment
can be substituted. In that case, interpret gains against the version that
built that reference. Use new output directories.

```powershell
$root = "data/bts-2025"
$batch = (Get-Content "$root/parallel-713-01/comparison.json" -Raw | ConvertFrom-Json).batch_id
uv run --locked python -m scripts.benchmark_query_options --batch "$root/parallel-713-01/gold/${batch}-v2" --output "$root/options-714-02"
uv run --locked python -m scripts.benchmark_candidate --inputs "$root" --reference "$root/annual-01" --output "$root/candidate-716-01" --year 2025 --repeat 5
```

Local measurements are in `fresh.json`, `replay.json`, `audit.json`,
`queries.json` and `query-memory.json`. Connection decisions and equivalence
are recorded in `candidate.json` and `comparison.json`. The `interfaces`
booleans record shortcut use. Any mismatch stops comparison before saving
the report.

## How to reproduce this run

1. Use the [BTS Reporting Carrier dataset](https://transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ).
   Save the [airport lookup](https://www.transtats.bts.gov/Download_Lookup.asp?Y11x72=Y_NVecbeg_VQ)
   as `data/bts-2025/airport-lookup`. The table and source files can change.
2. Download the 12 ZIPs linked below. Extract the CSV in each ZIP into
   `data/bts-2025/`. Keep the original filenames, including the parentheses in
   `On_Time_Reporting_Carrier_On_Time_Performance_(1987_present)_2025_1.csv`.
3. Run the following from the project root. Give each experiment a new output
   directory. The script refuses an existing directory to prevent accidental reuse.

```powershell
uv sync --locked
uv run --locked python scripts/benchmark_year.py --year 2025 --inputs data/bts-2025 --output data/bts-2025/production-01 --repeat 5
```

| Month (ZIP) | Records | CSV SHA-256 |
| --- | ---: | --- |
| [2025-01](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_1.zip) | 539,747 | `d7c7d59452cad1215d9605e8ff350a4bad7282750765084fe57928a5ad275453` |
| [2025-02](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_2.zip) | 504,884 | `fd6b7aa423cfe89be9d8dfa9374ffe23e6d42ea306b710b58313dba0ca0cfa0e` |
| [2025-03](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_3.zip) | 600,872 | `ba031a484a67f743869bc1284a09fa1de61cf35a6da010e87674a3dc128590d0` |
| [2025-04](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_4.zip) | 583,950 | `1124d8e68633acc2aeff5e1f1994a6bdc90af18370aa0440ad8bcbd2928f3307` |
| [2025-05](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_5.zip) | 605,648 | `644c6d36949a7d563b7dc44a3f5fe4091edfcf12384b7b1cd89324536e57f5f8` |
| [2025-06](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_6.zip) | 611,575 | `a5b0b743e01ea5c06fe721f4435923cab6ffc400b714823b614e187a2bea833e` |
| [2025-07](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_7.zip) | 631,428 | `8e1889b42eb9a78bad273d7bb415305e4fe86af4d154fe40203484c402081eb5` |
| [2025-08](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_8.zip) | 602,378 | `8300437f9b545871a3914fe33e4855fa15e3237c6aa3f6996d7e3f34abe6167f` |
| [2025-09](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_9.zip) | 562,439 | `6b189acc187fcb51deb4821f12b87ab68b43a1ea2a34e3bb073a8fd807b1120b` |
| [2025-10](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_10.zip) | 605,844 | `1162446fa628fd43729e28f5741bd1ad5b2a8012deace8efff6595c69f1b3070` |
| [2025-11](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_11.zip) | 570,550 | `6d6d63f3bb312a6695d4a8b17958bc47e4e71fdf7396ec882c9c9a61faa6efc2` |
| [2025-12](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_12.zip) | 582,304 | `ed0a645562652fe2d816fbcb13ba46df6e3306344d9c4728c7ce5fe57bbd0db5` |

- Batch Gold v2 · `aa59b240dd85dd87f5e4fa33be742d5d8279f1a76195de083c48beff53364f0d`
- Airport lookup (SHA-256) · `f92b5c2b90620432e020ee8a700c825acdf6ee8d306a8e815e79b13a80664ab7`

## Reading the local results

| File | Contents |
| --- | --- |
| `environment.json` | Start time in UTC, year, platform, Python, packages, CPU count and RAM |
| `fresh.json`, `replay.json` | Wall time, CPU time, process I/O, sampled memory, temporary SQLite file sizes, frame counts, catalog execution and stages |
| `strategy.json` | Gold decision, coverage, comparisons, auxiliary file bytes and batch counts |
| `comparison.json` | Optional equivalence check and measurements for both runs |
| `audit.json` | Audit time, batch ID, monthly coverage, airport checks, quality and delay populations |
| `queries.json` | Verified session opening time, number of result groups, individual timings and medians |

On the direct path Gold never opens SQLite. In that case the sampler omits
`gold_peak_temp_db_bytes` and the comparison reports `null`. The decision in
`strategy.json` and the [staging test](../../tests/test_gold_dedup.py) explain
the 0 bytes reported for integrated C. A missing sample alone cannot prove
that a file never existed.

The sampler waits 250 ms between observations. It records the nearest AeroFlow
frame on the pipeline thread. Frame counts help locate expensive code paths.
Scheduling and native calls can bias the sample. Profile individual operations
before attributing a duration to a specific function. RSS and temporary database
sizes are sampled maxima. Process I/O counters can include cached operations on
Windows. Disk capacity also needs to cover original CSVs, persistent layers,
journals and intermediate files.

One run on a single machine provides a baseline. Comparing a fresh build with
a replay measures reuse. To claim an optimization, repeat fresh builds with
the same inputs and hardware, changing one variable at a time. Compare retained
rows, lineage, exclusion reasons, counts and analytical results before accepting
a change.

[Architecture decisions](architecture-decisions.md) · [Pipeline](pipeline.md) · [Observability](observability.md) · [Gold contract](gold-contract.md)
