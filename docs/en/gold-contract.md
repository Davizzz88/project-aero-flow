<p align="center"><a href="../../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="../pt-BR/gold-contract.md">Português (Brasil)</a></p>

# Gold v2 analytical contract

## Input and exact deduplication

Gold combines explicitly selected [Bronze and Silver v7 pairs](pipeline.md).
Each record must occur exactly once in the matching Silver or quarantine file,
with the correct source digest and ordinal. Gold verifies the Bronze objects,
metadata, Silver manifests, schemas, hashes and counts before processing.
It rechecks Bronze and the initial Silver artifact hashes after reading each
source. Source column **sets** must match. Column order may differ.

1. Consolidate repeated selections of the same Bronze digest. Preserve
   selected copy counts in the batch identity and quality report. If Silver
   artifact bytes differ for one digest, require equal Silver and quarantine
   records before consolidation.
2. Align all original columns by name and compare the parsed values of
   accepted rows. Preserve case and whitespace. CSV quoting syntax has no
   effect. A hash indexes the comparison and the complete value sequence
   confirms equality.
3. Keep the first exact match in ascending digest and record order. Record
   each excluded copy and its retained source. Different values stay separate,
   even for the same candidate key. A correction can therefore appear as a
   second record. Counts describe observations and cannot establish the
   number of unique flights.

The [batch strategy](architecture-decisions.md#06--gold-deduplication) applies
these rules automatically. If accepted dates are disjoint across sources
and Silver flags no internal copies, each row retains its own provenance.
Otherwise Gold uses a temporary SQLite index and confirms values in
`rows.bin`. Both files stay in staging and are excluded from the published
batch. An integrity failure stops publication.

## Batch artifacts

| File | Contents |
| --- | --- |
| `facts.parquet` | Retained accepted records |
| `lineage.parquet` | All accepted copies, retention flags and links to retained records |
| `quarantine.parquet` | Silver rejections, separate from metric populations |
| `manifest.json` | Source identities, versions, Silver hashes, per-source and total counts, Gold hashes |

For every source and for the whole batch, `input = silver + quarantine`
and `silver = retained + excluded_exact_duplicates`. Verification precedes
[publication and reuse](pipeline.md#publication-and-recovery).

The [contract registry](../../src/aeroflow/contract_versions.py) binds Gold v2
to Silver v7 and [fixed reader schemas](../../src/aeroflow/gold/contract_v2_schemas.py).
This permits reading verified v2 data if the Silver writer evolves. Creating
a v2 batch still requires compatible writer schemas. Unsupported versions
fail closed.

## Measures and query dimensions

The `summarize` Python API queries the lineage with DuckDB and counts retained
records. The query reads one explicit Arrow file. Directory names such as
`retained=false` and `[ab]` cannot override columns or select other batches.
Supported dimensions are `date`, `weekday` (ISO Monday=1), `month`,
`year`, `airline`, `origin_id`, `destination_id`, `departure_hour`, and
`airport_id` when a role is supplied. Airport roles are `origin` and scheduled
`destination`; departure and arrival measures may be grouped by either role,
and the role labels the result. Origin and destination code lists are
descriptive, not historical identity. Route is the ordered pair of origin and
destination IDs. `Reporting_Airline` describes the reporting carrier, not a
corporate group. `FlightDate` is the source date, not an inferred arrival date.
Scheduled departure 2400 appears as the separate `24:00` bucket.

Airport IDs provide the grouping key because codes can change over time.
Departure delays grouped by destination describe departures headed to that
scheduled airport. Every retained record contributes once to each airport
role. Reconcile each role independently to avoid double counting.

## Rates and rankings

| Metric | Numerator | Denominator |
| --- | --- | --- |
| `cancellation` | Cancelled records | All retained records |
| `diversion` | Diverted records | All retained records |
| `departure_delay` | Eligible departures with `DepDelay >= 15` | Non-cancelled records with a measured departure delay, including diversions |
| `arrival_delay` | Eligible arrivals with `ArrDelay >= 15` | Non-cancelled, non-diverted records with a measured arrival delay |

Rates are fractions. A zero denominator gives `null`. For a combined period,
sum numerators and denominators before dividing. Each delay population
reconciles as `records = status_excluded + missing + denominator`.
Missing delays never count as zero minutes.

For example, take five retained records with one cancellation, one diversion
with a 20-minute departure delay, two ordinary records with departure/arrival
delays of (15, 14) and (0, 15), and one ordinary record missing both delays.
The departure rate is 2/3 and the arrival rate is 1/2. Cancellation and
diversion rates are each 1/5. Each delay measure has one eligible record
with a missing value.

The output includes exact duplicate exclusions and the excluded numerators
and denominators for each rate. Candidate-key repetitions within sources and within
the selected population are separately labelled. Both count retained rows.
The source flag reflects earlier eligible keys in Silver, including quarantined
rows. The selection flag considers retained records across the batch in source
digest and row order, before query filters. A repeated key alone never excludes a row.

### Delay distributions

For both departures and arrivals, `*_all_quantiles` covers all eligible,
non-null signed delays, and `*_delayed_quantiles` covers those >= 15 minutes.
Each list contains median, p90, p95 and p99 in that order. The sample sizes are
respectively `*_denominator` and `*_delayed`. Quantiles use exact ordered
observations and linear interpolation at zero-based index `p * (n - 1)`;
underlying delay values and results use floating-point arithmetic. Empty
populations produce null quantiles. Each grouping is computed from records;
percentiles are never added or averaged across groups.

### Ranking

`rank_metrics` compares numerator/denominator fractions exactly, gives equal
rates the same competition rank (1, 1, 3), and leaves undefined rates
unranked. Its optional minimum-volume filter uses that metric's denominator.
Each call ranks the entire supplied list; to rank airports separately for each
day or month, partition the results by period and call it for each partition.
Groups without observations are not synthesized by grouped queries.

## Quality

`quality_report` returns per-source and total counts, duplicate exclusions,
candidate repetitions, quarantined duplicate flags within their respective
sources, and quarantine-reason counts. A quarantined record can
have multiple reasons; reason counts do not have to sum to the quarantine total.
For date, airline, origin ID and destination ID, validly formatted raw fields
are counted as **provisional** attributions, and missing or invalid fields are
unattributable. A malformed row with unequal field count is unattributable for
all four dimensions. These checks do not establish factual validity or verify
IDs against a reference table. Each dimension reconciles independently to the
quarantine total; do not add dimensions as independent records.
Gold v2 quality attribution uses the Silver v7 field rules in `silver_v7_field_rules.py`;
future Silver rule changes must not silently change these Gold v2 results.

## Python usage

```python
from pathlib import Path

from aeroflow.gold.query import rank_metrics
from aeroflow.gold.session import GoldSession
from aeroflow.pipeline import run_pipeline

result = run_pipeline(Path("path/to/flights.csv"), Path("data"), "BTS monthly CSV")
with GoldSession(result.gold) as session:
    airports = session.summarize(("airport_id",), airport_role="origin")
    ranking = rank_metrics(airports, "departure_delay", minimum_denominator=100)
    by_route = session.summarize(("origin_id", "destination_id"))
    quality = session.quality_report()
```

The [REST API](api.md) and [CLI](cli.md) use the same calculations.
`GoldSession` verifies the batch when opened and reuses one DuckDB connection.
Keep batch files stable until the session closes. A session has no snapshot
isolation and cannot be shared across threads. Standalone `summarize` and
`quality_report` verify the batch on every call.

## Typed results and monthly audit

The [result types](../../src/aeroflow/gold/results.py) describe the existing
dictionary keys. `SummaryRow` contains required measures and optional grouping
dimensions. An airport role is present when requested. Empty aggregate
populations can produce null code lists, rates and quantiles. Ranking summary
rows returns `RankedRow` with a nullable rank. The ranking function also
accepts the original partial dictionaries. `QualityReport` maps each digest
and the overall total to `QualityCounts`. All these results remain plain
dictionaries in both standalone calls and sessions.

[`audit_months`](../../src/aeroflow/gold/audit.py) verifies a Gold batch and
an explicitly supplied BTS airport lookup. It requires exactly the requested
set of months among retained observations. Use the first day of each month.
The audit checks the delay populations, denominators, null-rate behavior,
monthly sums of integer measures and agreement with the quality report.
The overall query recomputes rates and percentiles from the whole selection.
An invalid reference file, unexpected months or inconsistent totals fail
the audit. The batch remains available for diagnosis.

The audit reports distinct observed days, unknown origin and destination IDs,
changes in code-to-ID mappings in either direction, cancellation-code
discrepancies, populated diversion outcomes on non-diverted records and
cancelled records with a departure delay. These observations do not change
Silver acceptance or Gold populations. The first and last observed dates of
each mapping reflect this selection only. The reference digest identifies
the lookup used for membership checks. It cannot establish historical validity.
A month with only quarantined rows is absent from the retained selection.
Quarantine counts and provisional attributions remain separate from monthly
metrics. See [the worked example](multi-month-validation.md).

---

[API](api.md) · [CLI](cli.md) · [Pipeline](pipeline.md) · [Quarterly validation](multi-month-validation.md)
