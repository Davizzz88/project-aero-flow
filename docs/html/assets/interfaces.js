"use strict";

const writable = [
  [
    "POST",
    "/files",
    t(
      "Upload one UTF-8 CSV in the multipart file field. Returns file_id, filename, size_bytes and ingested_at. Default limit 512 MiB, configurable with AEROFLOW_MAX_UPLOAD_BYTES.",
      "Um CSV UTF-8 no campo multipart file → file_id, filename, size_bytes e ingested_at. Limite padrão de 512 MiB, configurável em AEROFLOW_MAX_UPLOAD_BYTES.",
    ),
  ],
  [
    "GET",
    "/files",
    t("List registered files without parameters.", "Sem parâmetros → arquivos registrados no catálogo."),
  ],
  [
    "GET",
    "/files/{file_id}",
    t("Look up file metadata by SHA-256.", "SHA-256 do conteúdo → metadados do arquivo."),
  ],
  [
    "POST",
    "/jobs",
    t(
      "Submit file_ids in selection order. HTTP 202 returns a job_id and pending status.",
      "JSON com a lista file_ids → HTTP 202 com job_id e status pending. A lista mantém a ordem das fontes.",
    ),
  ],
  [
    "GET",
    "/jobs",
    t(
      "List jobs newest first, including progress and final summaries when available.",
      "Histórico das tarefas em ordem decrescente de criação, com progresso e resumo final quando disponíveis.",
    ),
  ],
  [
    "GET",
    "/jobs/{job_id}",
    t(
      "Poll for status, current_stage, progress, execution_id and summary. On success use batch_id. Check error on failure.",
      "Consulte status, current_stage, progress, execution_id e summary. Em caso de sucesso, use batch_id. Em caso de falha, verifique error.",
    ),
  ],
  [
    "GET",
    "/batches/{batch_id}",
    t(
      "Inspect batch versions, files and verified counts.",
      "ID do lote → versões, arquivos e contagens verificadas.",
    ),
  ],
  [
    "GET",
    "/batches/{batch_id}/files",
    t(
      "List source files, available names, selected copies and counts per source.",
      "ID do lote → arquivos de origem, nomes disponíveis, cópias selecionadas e contagens por fonte.",
    ),
  ],
  [
    "GET",
    "/executions",
    t(
      "Tracked runs across interfaces, newest first. Use limit (1–1,000, default 50) and offset (default 0).",
      "Execuções de todas as interfaces, das mais recentes às mais antigas. Use limit (1 a 1.000, padrão 50) e offset (padrão 0).",
    ),
  ],
  [
    "GET",
    "/executions/{execution_id}",
    t(
      "Inspect the summary and ordered attempts using a 32-character lowercase hexadecimal ID.",
      "Use o ID hexadecimal de 32 caracteres minúsculos para consultar o resumo e as tentativas em ordem.",
    ),
  ],
];

const shared = [
  [
    "GET",
    "/health",
    t(
      "Check liveness. A successful response does not verify the data.",
      "Sem parâmetros → status ok se o servidor responder. Não verifica a integridade dos dados.",
    ),
  ],
  [
    "GET",
    "/batches",
    t(
      "List verified batches with versions, sources and counts.",
      "Sem parâmetros → lista de lotes verificados. Cada um informa versões, origens e contagens.",
    ),
  ],
  [
    "GET",
    "/quality",
    t(
      "Get totals and quality per source, including rejections and repeated records. Accepts batch_id only.",
      "Somente batch_id → qualidade geral e por fonte, incluindo quarentena e repetições.",
    ),
  ],
  [
    "GET",
    "/airports",
    t(
      "Group by airport ID. Set airport_role to origin or destination.",
      "airport_role obrigatório (origin ou destination) → indicadores por ID de aeroporto.",
    ),
  ],
  [
    "GET",
    "/airlines",
    t(
      "Optional filters return measures by reporting airline.",
      "Filtros opcionais → indicadores por companhia informante.",
    ),
  ],
  [
    "GET",
    "/routes",
    t(
      "Optional filters return directed pairs of origin and scheduled destination.",
      "Filtros opcionais → pares direcionais de origem e destino programado.",
    ),
  ],
  [
    "GET",
    "/delays",
    t(
      "Group rates, counts and quantiles by overall, date, month, year, weekday or departure_hour.",
      "group_by aceita overall, date, month, year, weekday ou departure_hour → quantis, taxas e contagens.",
    ),
  ],
  [
    "GET",
    "/rankings",
    t(
      "Choose airline, airport or route for group_by. Set metric to cancellation, diversion, departure_delay or arrival_delay. Only airport requires airport_role. Filter with minimum_denominator.",
      "group_by aceita airline, airport ou route. metric aceita cancellation, diversion, departure_delay ou arrival_delay. Exige airport_role apenas para airport. minimum_denominator filtra o volume mínimo.",
    ),
  ],
  [
    "GET",
    "/metrics",
    t(
      "HTTP counts, errors and latency. The catalog field is null in read-only mode.",
      "Requisições HTTP, erros e latência. O campo catalog é nulo no modo somente leitura.",
    ),
  ],
];

const commands = [
  [
    "",
    "ingest --source flights.csv",
    t(
      "Publish a local file with optional provenance. Returns the Bronze path.",
      "Caminho e descrição opcional → caminho Bronze.",
    ),
  ],
  [
    "",
    "silver --bronze FILE.raw",
    t(
      "Validate a published Bronze file and return its Silver v7 directory.",
      "Arquivo Bronze publicado → diretório Silver v7.",
    ),
  ],
  [
    "",
    "gold --pair BRONZE SILVER",
    t(
      "Repeat --pair for multiple verified pairs. Returns a Gold v2 directory.",
      "Repita --pair para vários pares verificados → diretório Gold v2.",
    ),
  ],
  [
    "",
    "pipeline --source flights.csv",
    t(
      "Repeat --source with optional descriptions. Returns Bronze and Silver pairs in sources and the consolidated path in gold.",
      "Uma ou várias opções --source com descrições opcionais → sources com os pares Bronze/Silver e gold com o lote.",
    ),
  ],
  [
    "",
    "report --batch BATCH",
    t(
      "Choose --group-by dimensions and optionally --rank to return a JSON array of summaries or rankings.",
      "Selecione dimensões com --group-by e, se desejar, --rank → lista JSON de resumos ou ranking.",
    ),
  ],
  [
    "",
    "audit --batch BATCH",
    t(
      "Inspect quality or use --month YYYY-MM for each expected month with --airport-lookup for totals, coverage, codes and discrepancies.",
      "Lote → relatório de qualidade. Para auditar meses, combine --month AAAA-MM para cada mês com --airport-lookup e o arquivo de referência. O resultado inclui totais, meses, códigos e discrepâncias.",
    ),
  ],
  [
    "",
    "benchmark --batch BATCH",
    t(
      "Time session setup and queries in seconds. Use --repeat to measure the median query time and group count.",
      "Consulta e --repeat → tempos em segundos da abertura da sessão e das consultas, mediana e número de grupos.",
    ),
  ],
  [
    "",
    "metrics",
    t(
      "Inspect execution, stage and queue aggregates in the selected catalog.",
      "Consulte os agregados de execuções, etapas e fila do catálogo.",
    ),
  ],
  [
    "",
    "history --limit 10 --offset 0",
    t(
      "List recent runs and summaries. Use --data-root to select the catalog.",
      "Liste as execuções recentes e os resumos. Use --data-root para selecionar o catálogo.",
    ),
  ],
  [
    "",
    "execution EXECUTION_ID",
    t(
      "Inspect the execution and its ordered attempts without rerunning the pipeline.",
      "Examine a execução e suas tentativas em ordem sem reprocessar o lote.",
    ),
  ],
];

const functions = [
  [
    "",
    "extract_csv",
    t(
      "Extract a named ZIP member with a byte limit and return its CSV path.",
      "ZIP, membro, pasta e limite em bytes → caminho do CSV extraído.",
    ),
  ],
  [
    "",
    "profile_flights",
    t(
      "Inspect a CSV in blocks. FlightProfile includes totals, status groups and missing fields per group.",
      "CSV e tamanho do bloco → FlightProfile com total, grupos de status e campos vazios por grupo.",
    ),
  ],
  [
    "",
    "assess_operation_flags / partition_by_flags",
    t(
      "Review or partition Cancelled and Diverted flags in a DataFrame. These helpers are separate from Silver validation.",
      "DataFrame com Cancelled e Diverted → observações ou três grupos de indicadores. A revisão de indicadores é auxiliar e não substitui a validação Silver.",
    ),
  ],
  [
    "",
    "ingest_local / build_silver / prepare_gold",
    t(
      "Run an individual stage and return a verified path. Use the high-level pipeline for catalog integration.",
      "Execução individual das camadas → caminhos de artefatos verificados. O pipeline de alto nível integra o catálogo.",
    ),
  ],
  [
    "",
    "run_pipeline / run_pipeline_many",
    t(
      "Provide a file or ordered PipelineInput collection. Returns PipelineResult or BatchResult.",
      "Um arquivo ou seleção ordenada de PipelineInput → PipelineResult ou BatchResult.",
    ),
  ],
  [
    "",
    "GoldSession / summarize",
    t(
      "Query a batch by dimensions for a list of SummaryRow objects. A session supports repeated queries after one verification.",
      "Caminho do lote e dimensões → lista de SummaryRow. A sessão permite repetir consultas após uma verificação inicial.",
    ),
  ],
  [
    "",
    "rank_metrics",
    t(
      "Supply summary rows, metric and minimum denominator. Returns RankedRow with a rank, or null when the rate has no denominator.",
      "Resumos, métrica e denominador mínimo → RankedRow com rank ou null para taxas indefinidas.",
    ),
  ],
  [
    "",
    "quality_report / audit_months",
    t(
      "Read QualityReport for a batch. With expected months and a BTS lookup, the extended audit checks coverage, IDs and reconciliation.",
      "Um lote → QualityReport. Com meses esperados e referência BTS, a auditoria também verifica cobertura, IDs e reconciliação das medidas.",
    ),
  ],
  [
    "",
    "Catalog(root).operations",
    t(
      "Use metrics(), history(limit=10), stages(key) or detail(key) to inspect local processing. The app keeps its own HTTP snapshot in app.state.http_metrics.snapshot().",
      "Use metrics(), history(limit=10), stages(key) ou detail(key) para inspecionar o processamento local. A API mantém seu próprio resumo HTTP em app.state.http_metrics.snapshot().",
    ),
  ],
];

const serverExample = `$env:AEROFLOW_BATCH = $null
$env:AEROFLOW_DATA_ROOT = "data"
uv run --locked uvicorn aeroflow.api:create_app --factory --host 127.0.0.1 --port 8000`;

const apiExample = `$ErrorActionPreference = "Stop"
$base = "http://127.0.0.1:8000/api/v1"
$file = Invoke-RestMethod "$base/files" -Method Post -Form @{file = Get-Item ./flights.csv}
$body = @{file_ids = @($file.file_id)} | ConvertTo-Json
$request = Invoke-RestMethod "$base/jobs" -Method Post -Body $body -ContentType "application/json"
do {
    $job = Invoke-RestMethod "$base/jobs/$($request.job_id)"
    if ($job.status -in "pending", "running") { Start-Sleep -Seconds 2 }
} while ($job.status -in "pending", "running")
if ($job.status -ne "completed") { throw "$($job.status) $($job.error)" }
$job.summary
$id = $job.batch_id
$url = "$base/delays?group_by=month&batch_id=$id&limit=100"
$offset = 0
$months = @(do {
    $page = Invoke-RestMethod "$url&offset=$offset"
    $page.items
    $offset += $page.items.Count
} while ($offset -lt $page.total))
$quality = Invoke-RestMethod "$base/quality?batch_id=$id"
@{months=$months; quality=$quality} | ConvertTo-Json -Depth 30 | Out-File report-api.json -Encoding utf8 -NoClobber`;

const cliExample = `$ErrorActionPreference = "Stop"
function Invoke-AeroFlow {
    $result = uv run --locked aeroflow @args
    if ($LASTEXITCODE -ne 0) { throw "AeroFlow ($LASTEXITCODE)" }
    $result | ConvertFrom-Json
}
$batch = Invoke-AeroFlow pipeline --source flights.csv --data-root data
$months = @(Invoke-AeroFlow report --batch $batch.gold --group-by month)
$quality = Invoke-AeroFlow audit --batch $batch.gold
@{months=$months; quality=$quality} | ConvertTo-Json -Depth 30 | Out-File report-cli.json -Encoding utf8 -NoClobber`;

const pythonExample = `import json
from pathlib import Path
from aeroflow.pipeline import PipelineInput, run_pipeline_many
from aeroflow.gold.session import GoldSession

files = [PipelineInput(Path("flights.csv"), "BTS CSV")]
batch = run_pipeline_many(files, Path("data"))
with GoldSession(batch.gold) as session:
    report = {
        "months": session.summarize(("month",)),
        "quality": session.quality_report(),
    }
with Path("report-python.json").open("x", encoding="utf-8") as out:
    json.dump(report, out, default=str, allow_nan=False)`;
