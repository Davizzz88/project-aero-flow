<p align="center"><a href="../../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="../pt-BR/cli.md">Português (Brasil)</a></p>

# AeroFlow command-line guide

From the project root, run `uv sync --locked` once. Use `uv run aeroflow`
or `uv run python -m aeroflow`. Run `uv run aeroflow --help` to list commands,
`uv run aeroflow report --help` for query options and `uv run aeroflow --version`
to check the installed version.

The `ingest`, `gold` and `pipeline` commands register published artifacts in
`<data-root>/catalog.sqlite3`. Point the [API](api.md) at the same root with
`AEROFLOW_DATA_ROOT` for immediate access to new files and batches.
The CLI uses `--data-root` (default `data`) independently of this server setting.
CLI commands run synchronously. Only HTTP submissions create queue entries.

## Build a batch

Replace the sample paths with local files. Extract the CSVs before using
`pipeline`. All write commands accept `--data-root`, which defaults to
`data`. Each stage uses its own subdirectory under that root.

```powershell
$result = uv run aeroflow pipeline --source july.csv --description "BTS July" --source august.csv --description "BTS August" --data-root data/example | ConvertFrom-Json
uv run aeroflow report --batch $result.gold --group-by month
```

Repeat `--source` for each file. Give one description per file in the
same order, or omit all descriptions to record only the local file name.
Use accurate descriptions for provenance and keep secrets out of them.
The pipeline returns `sources` with the Bronze and Silver paths in input
order and `gold` with the combined batch path. A failed stage leaves earlier
completed stages available for a retry.

To run the stages individually, use the following commands.

```powershell
$b = uv run aeroflow ingest --source july.csv --description "BTS July" | ConvertFrom-Json
$s = uv run aeroflow silver --bronze $b.bronze | ConvertFrom-Json
$g = uv run aeroflow gold --pair $b.bronze $s.silver | ConvertFrom-Json
uv run aeroflow audit --batch $g.gold
```

Repeat `--pair BRONZE SILVER` to select more sources in `gold`. The
[Gold selection rules](gold-contract.md) also apply to `pipeline`.

## Query an existing batch

`report`, `audit` and `benchmark` require the directory of a verified batch.
Pass `--batch` explicitly or set `AEROFLOW_BATCH` in the current shell.
The command-line option takes precedence. There is no automatic selection
of the latest directory.

Using the pipeline result above, run the following in PowerShell.

```powershell
uv run aeroflow report --batch $result.gold --group-by airline --rank departure_delay --minimum-denominator 100
uv run aeroflow audit --batch $result.gold
uv run aeroflow benchmark --batch $result.gold --group-by airline --repeat 3
```

For the [quarterly validation](multi-month-validation.md), set `$quarter` to
the three-month batch directory and include every expected month.

```powershell
uv run aeroflow audit --batch $quarter --month 2026-07 --month 2026-08 --month 2026-09 --airport-lookup data/bts-2026/airport-lookup
```

## Reports, audits and timings

- `report` returns a JSON array. Omit `--group-by` for the overall summary.
  Repeat it to group by several dimensions, such as `--group-by origin_id
  --group-by destination_id` for directed routes. Use `--group-by airport_id`
  with `--airport-role origin` or `--airport-role destination`.
- `--start-date` and `--end-date` are inclusive flight dates in YYYY-MM-DD
  format. Filter by reporting carrier and airport IDs with `--airline`,
  `--origin-id` and `--destination-id`. Rates are fractions. An undefined
  rate is JSON `null`. Ranking applies across the entire result.
- `audit` returns source and total quality counts. For monthly checks,
  supply both the complete list of expected `--month YYYY-MM` values
  and a BTS `--airport-lookup` file. Findings remain visible in the output.
- `benchmark` accepts the same groups and filters as `report`. It measures
  opening a verified Gold session once, then repeats the query in that
  session. Times are in seconds. The median covers only query timings.
  Ingestion, Silver and Gold preparation are outside this measurement.

## Automatic monitoring

On an interactive terminal, `pipeline`, `ingest`, `silver` and `gold` print
progress and a final summary to stderr. Redirecting stderr suppresses this
display. The original JSON result stays on stdout. Explicit log levels switch
stderr to structured events. The default log file is
`<data-root>/logs/aeroflow.jsonl`.

These optional commands inspect the existing catalog without processing files
or starting the API. History is newest first, with a default limit of 50 and
a maximum of 1,000. The offset starts at zero.

```powershell
uv run --locked --quiet aeroflow metrics --data-root data
$runs = uv run --locked --quiet aeroflow history --data-root data --limit 10 --offset 0 | ConvertFrom-Json
if ($runs) { uv run --locked --quiet aeroflow execution $runs[0].execution_id --data-root data }
```

See [observability](observability.md) for alerts, retention and HTTP metrics.

## Scripting

Set `AEROFLOW_LOG_LEVEL=INFO` for [structured events on stderr](observability.md).
Keep stderr separate when piping stdout to a JSON reader.

Successful data commands write one JSON value to stdout. Dates use ISO
format and paths are strings. Errors go to stderr. Exit code 0 indicates
success, 1 indicates a processing failure and 2 indicates invalid arguments.
Check `$LASTEXITCODE` before using another command's output in PowerShell.

---

[API](api.md) · [Pipeline](pipeline.md) · [Gold](gold-contract.md) · [Quarterly validation](multi-month-validation.md)
