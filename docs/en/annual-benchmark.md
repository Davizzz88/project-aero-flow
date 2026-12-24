<p align="center"><a href="../../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="../pt-BR/annual-benchmark.md">Português (Brasil)</a></p>

# Annual benchmark · January–December 2025

The 12 BTS files contained **7,001,619 records** in 3,169,093,156 bytes.
The initial build took **2 h 32 min 16 s**. Repeating the same selection
reused all 25 stages in **19.21 s**. Both runs produced the same Gold batch ID.

[Gold](../../src/aeroflow/gold/prepare.py) accounted for **91.69%** of the
initial wall time. Of the 35,573 pipeline samples, 32,125 pointed to
`seen.execute` in `_lineage_record`, where SQLite checks and inserts each row
in the temporary deduplication index. This database reached **11.45 GB** before
cleanup. Isolate that operation first in a controlled experiment. The current
key combines a hash and the canonical row contents. Any alternative must
preserve exact comparison and deterministic selection of the retained record.

## What the measurements cover

The [benchmark script](../../scripts/benchmark_year.py) calls `run_pipeline_many` with
twelve local CSVs in calendar order. The first pass creates a data root. The replay
uses that same directory and repeats the selection in the same Python process.
The OS file cache remains enabled. Each pass includes Bronze, Silver, Gold and
catalog registration. Download, extraction, interpreter startup, the audit and
analytical queries are outside the pipeline timer.

### Time and resources

The December 24, 2026 run used the pipeline at `be5d06a` on Windows 11,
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
database grew from 9.73 to 11.39 GB. These windows show an association.
To investigate the cause, compare the cost of building the index with the cost
of reading and serializing the same rows, keeping selection and order fixed.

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
uv run --locked python scripts/benchmark_year.py --year 2025 --inputs data/bts-2025 --output data/bts-2025/annual-01 --repeat 5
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
| `audit.json` | Audit time, batch ID, monthly coverage, airport checks, quality and delay populations |
| `queries.json` | Verified session opening time, number of result groups, individual timings and medians |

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
