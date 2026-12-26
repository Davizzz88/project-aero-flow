<p align="center"><img src="docs/assets/banner.svg" alt="AeroFlow Intelligence · 2025 BTS benchmark with 7,001,619 flight records, 14 airlines and 6,938 directed routes. Sequential build in 7 min 01 s." width="100%"></p>

<p align="center">
  <img src="docs/assets/stack.svg" alt="Python 3.14 · FastAPI · DuckDB · SQLite · Apache Parquet" width="585">
  <a href="https://github.com/Davizzz88/project-aero-flow/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush"><img src="https://github.com/Davizzz88/project-aero-flow/actions/workflows/ci.yml/badge.svg?branch=main&amp;event=push" alt="CI status on main"></a>
</p>

<p align="center"><strong>English</strong> &nbsp;·&nbsp; <a href="README.pt-BR.md">Português (Brasil)</a></p>

**Which airlines and routes have the most delays?** AeroFlow Intelligence
processes historical CSVs from the US [Bureau of Transportation Statistics (BTS)](https://www.transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ)
and calculates delay, cancellation and diversion rates. Trace each record
back to its source row and check which observations went into each measure.

<p align="center"><img src="docs/assets/flow.svg" alt="CLI, REST API and Python share one local pipeline. Bronze preserves the BTS CSV. Silver validates rows and separates quarantine. Gold compares original fields and stores facts and lineage. DuckDB produces JSON reports. SQLite tracks runs and the pipeline emits logs and metrics." width="100%"></p>

## 2025 performance benchmark

The [annual validation](docs/en/annual-benchmark.md#sequential-candidate-validation)
processed **7,001,619 records** from 12 BTS files in **7 min 01 s**, down
from 2 h 32 min 16 s on the same machine. All 27 Silver and Gold Parquet
checksums and 6,965 analytical results matched. The sequential build used
523 MiB of peak resident memory. The audit and queries were timed separately.

## July–September 2026 results

| Measure | Records | Denominator | Rate |
| --- | ---: | ---: | ---: |
| Departure delay | 469,335 | 1,777,918 | 26.40% |
| Arrival delay | 461,930 | 1,769,836 | 26.10% |
| Cancellation | 32,707 | 1,810,625 | 1.81% |
| Diversion | 8,082 | 1,810,625 | 0.45% |

A delay of **15 minutes** counts toward the rate. A diverted flight can
have a valid departure time but falls outside the arrival delay calculation.
The [quarterly validation](docs/en/multi-month-validation.md) includes the
source CSVs, monthly calculations and quality checks.

## Quick start

Install Python 3.14 and [uv](https://docs.astral.sh/uv/). From the project root,
run the following commands in PowerShell.

```powershell
uv sync --locked
uv run aeroflow --help
```

Download a [BTS monthly file](docs/en/multi-month-validation.md#reproduce-the-selection)
and extract its CSV. Set `$source` to the local file. Use a filesystem
with hard links, locking and atomic renames.

```powershell
$source = "path/to/flights.csv"
$result = uv run aeroflow pipeline --source $source --data-root data | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw "Pipeline failed" }
uv run aeroflow report --batch $result.gold --group-by airline
uv run aeroflow audit --batch $result.gold
```

The report shows counts, rates and delay percentiles per carrier. The audit
reconciles accepted, quarantined and excluded records. JSON rates are
fractions, with `null` for a zero denominator.

## Architecture and technologies

The **CLI** calls Python functions directly. The **REST API** uses the same
pipeline and lets you monitor processing through a local queue. Both can
access the same files and batches when configured with the same data root.

| Component | Role |
| --- | --- |
| Python and PyArrow | Preserve the CSV in Bronze, validate rows in Silver and consolidate the selection in Gold. |
| Parquet and DuckDB | Store typed records and query lineage to calculate metrics. |
| SQLite | Track files, jobs, batches and individual stage attempts. |
| FastAPI and Pydantic | Receive files, validate parameters and serve JSON results. |

```text
src/aeroflow/
├── api/              HTTP routes, request and response models
├── cli.py            Terminal commands
├── pipeline.py       Shared batch orchestration
├── jobs.py           Local queue worker
├── infrastructure/   Catalog, run journals and checksums
├── ingestion/        Archive extraction and Bronze publication
├── validation/       Silver rules and quarantine
└── gold/             Deduplication, queries and audits
```

## Documentation

| I want to… | Guide |
| --- | --- |
| Understand the technical choices | [Architecture decisions](docs/en/architecture-decisions.md) |
| Explore the flow and local files | [Interactive map](docs/html/data-flow.html) · Keep the entire [docs/html](docs/html) folder together and open the HTML locally |
| Understand ingestion, Silver and recovery | [Pipeline and data contracts](docs/en/pipeline.md) |
| Build, query or time a batch in the terminal | [CLI](docs/en/cli.md) |
| Upload files, monitor jobs or query batches | [REST API](docs/en/api.md) |
| Interpret rates, exclusions, quantiles and rankings | [Gold analytical contract](docs/en/gold-contract.md) |
| Reproduce the three-month audit | [Quarterly validation](docs/en/multi-month-validation.md) |
| Measure the pipeline on twelve monthly files | [Annual benchmark](docs/en/annual-benchmark.md) |
| Trace a request and monitor a job across stages | [Logs, progress and operational metrics](docs/en/observability.md) |
| Reproduce checks and investigate failures | [Continuous integration](docs/en/ci.md) |

> [!IMPORTANT]
> The [local API](docs/en/api.md#process-files-locally) is for one user and has no authentication.
> Keep the server on `127.0.0.1`.

## Tests and quality

For every pull request targeting `main`, CI checks code quality, runs tests
on Ubuntu and Windows and verifies the installed package. The suite uses
synthetic data and runs without a BTS download.

```shell
uv run --locked python scripts/run_pytest.py -q -rs
```

See the [CI guide](docs/en/ci.md) to reproduce all four checks, find the logs
and understand what blocks a merge.

Keep raw data, generated artifacts, logs and local settings outside version
control. The default `data/` root is listed in `.gitignore`. Check any custom data root or
export destination before sharing changes.
