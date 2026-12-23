<p align="center"><a href="../../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="../pt-BR/multi-month-validation.md">Português (Brasil)</a></p>

# Multi-month validation - July to September 2026

## Reproduce the selection

The [BTS Reporting Carrier data dictionary](https://transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ)
describes the input fields. Save the original ZIPs for
[July](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2026_7.zip),
[August](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2026_8.zip)
and [September](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2026_9.zip)
under `data/bts-2026/`. Save the [airport ID lookup](https://www.transtats.bts.gov/Download_Lookup.asp?Y11x72=Y_NVecbeg_VQ)
as `airport-lookup` in the same directory. This run used the two columns
`Code,Description` and 6,923 unique IDs. The lookup may change over time.

Run the example from the project root in the synced Python environment.
It preserves the ZIPs and reuses previously extracted local CSVs. Compare
their SHA-256 values below to identify the exact inputs used here.

```python
from datetime import date
from pathlib import Path

from aeroflow.gold.audit import audit_months
from aeroflow.ingestion.archives import extract_csv
from aeroflow.pipeline import PipelineInput, run_pipeline_many

root = Path("data/bts-2026")
months = [date(2026, m, 1) for m in (7, 8, 9)]
inputs = []
for month in months:
    stem = "On_Time_Reporting_Carrier_On_Time_Performance_"
    suffix = f"_{month.year}_{month.month}"
    archive = root / f"{stem}1987_present{suffix}.zip"
    member = f"{stem}(1987_present){suffix}.csv"
    source = root / member
    if not source.exists():
        extract_csv(archive, member, root, max_bytes=400_000_000)
    origin = f"https://transtats.bts.gov/PREZIP/{archive.name} | {member}"
    inputs.append(PipelineInput(source, origin))

result = run_pipeline_many(inputs, root)
report = audit_months(result.gold, months, root / "airport-lookup")
print(report.batch_id, report.quality["total"])
for row in report.months:
    print(row["month"], row["records"], row["departure_delay_rate"])
print(report.checks, report.code_variations)
```

| Month | Extracted CSV SHA-256 |
| --- | --- |
| July | `8bfb524f10ae2c30048e91f4cf1e4910dadca217eb68b9b12b5ac16ab3bf4c34` |
| August | `a5e1f6db4d53d5c924edc4e75d0b5615e101bf7b8dfc64ba832e4901968bd2e6` |
| September | `9bcf78608eb40b96a91385903183184bdd07aef5ffe233ea83bf286e7aa59253` |

## Observations from the three files

The CSV headers matched in order and contained 110 fields each. All records
had the expected field count and a flight date in the file's stated month.
All 92 dates were represented. Each Silver v7 batch had zero quarantined
records, zero exact duplicates and zero repeated candidate keys.

| Period | Records | Cancelled | Diverted | Departures delayed / measured | Arrivals delayed / measured |
| --- | ---: | ---: | ---: | ---: | ---: |
| July | 631,970 | 16,530 | 3,402 | 180,564 / 615,440 (29.34%) | 173,461 / 612,038 (28.34%) |
| August | 608,389 | 11,313 | 2,869 | 159,617 / 597,076 (26.73%) | 159,636 / 594,207 (26.87%) |
| September | 570,266 | 4,864 | 1,811 | 129,154 / 565,402 (22.84%) | 128,833 / 563,591 (22.86%) |
| Quarter | 1,810,625 | 32,707 | 8,082 | 469,335 / 1,777,918 (26.40%) | 461,930 / 1,769,836 (26.10%) |

The quarter uses combined numerators and denominators. A diverted flight
can enter the departure population. The arrival population excludes both
cancelled and diverted records. See the [Gold contract](gold-contract.md)
for the 15-minute threshold, eligibility and percentile definitions.

## Controlled overlap

The original months are disjoint. To test cross-file duplication, a separate
run selected the first 3,000 records per month. File A used positions 1-2,000
and file B used positions 1,001-3,000, reversing the order of the columns
and their values in file B. Gold retained 9,000 of the 12,000 inputs, excluded
exactly 3,000 duplicates and linked each excluded record to the lower source
digest. These derived files were temporary and never entered the quarter.

## Verification on 20 December 2026

Gold v2 retained all 1,810,625 records. There were zero exact duplicates
and zero repeated candidate keys across the retained selection. Reversing
the input order reused the same batch. The checks covered all fact and
lineage rows, their retained source references and all three input hashes.
An independent Python CSV pass reproduced the counts and all four quantiles
for signed and delayed-only departure and arrival populations, monthly and
overall, within floating-point tolerance. Totals also agreed for 6,263 routes,
12 reporting carriers and 354 airports in each role.

Every airport ID appeared in the reference. ID 14027 had code PBI from
July 1 through July 31 and DJT from August 1 through September 30 in these
files. Grouping by ID kept its 6,061 origin and 6,062 destination records
together within each role. These are observed dates, not an official
effective-date history.

Cancelled flights with a populated departure delay numbered 1,065 in July,
658 in August and 212 in September. All 1,935 remained in the cancellation
population and were excluded from both delay rates. The audit found no
cancellation-code discrepancies or diversion outcomes on non-diverted rows.

- Airport lookup SHA-256 is `f92b5c2b90620432e020ee8a700c825acdf6ee8d306a8e815e79b13a80664ab7`.
- Gold batch ID is `4da6268a5cd89918a1a7b0f6e5a5617902a6a5e2c3f419fdf964f1acc74a7991`.
- The local report is `data/bts-2026/audit-4da6268a5cd8.json`. Original data,
  generated batches and this report are ignored by Git. The example above
  returns the report in memory.

## REST API validation

On 21 December 2026, a local Uvicorn server started with an empty temporary
data root. Each of the three original CSVs was uploaded via `POST /api/v1/files`.
A single `POST /api/v1/jobs` request selected the three returned IDs. The
server returned HTTP 202 and the job progressed from pending through Silver
and Gold to completed. Processing after upload took 22 minutes 30 seconds.
The temporary deduplication database exceeded 2.6 GB during Gold processing.

The resulting ID matched the audited batch above. The overall result,
all three monthly rows and the full quality report matched the audit JSON
for 1,810,625 retained records. After restarting Uvicorn on the same root,
the job history and all three source links were available. Queries returned
12 reporting airlines, 354 origin airports and 6,263 ranked routes without
another submission. The temporary data root was then removed.

---

[API](api.md) · [CLI](cli.md) · [Pipeline](pipeline.md) · [Gold](gold-contract.md)
