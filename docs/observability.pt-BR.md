<p align="center"><a href="../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="observability.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Logs estruturados e identificadores de execução

Defina `AEROFLOW_LOG_LEVEL=INFO` para acompanhar uma execução. O AeroFlow
escreve um objeto JSON por evento em **stderr**. Os resultados da CLI continuam
em **stdout**. Cada evento inclui data e hora em UTC, nível, nome e `execution_id`.

## Acompanhar um pipeline local

Use o PowerShell 7 na raiz do projeto. Substitua o caminho pelo de um CSV local.
O redirecionamento substitui `pipeline.log` no diretório atual.

```powershell
$env:AEROFLOW_LOG_LEVEL = "INFO"
$source = "path/to/flights.csv"
$result = uv run --locked --quiet aeroflow pipeline --source $source --data-root data 2> pipeline.log | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw "Check pipeline.log" }
$result.gold
Get-Content pipeline.log | ForEach-Object { $_ | ConvertFrom-Json } |
    Select-Object event, execution_id, run_id, duration_seconds, reused
```

Filtre por `execution_id` para acompanhar um comando. Cada camada recebe
um `run_id` próprio quando o histórico SQLite registra a tentativa. Procure
esse ID em `<data-root>/<layer>/ingestion_runs.sqlite3`. Uma falha antes
da abertura do histórico pode ter ID de execução sem ID de tentativa.

- `run.started` vincula a tentativa à camada. O evento `.completed` de cada
  camada informa o tempo em segundos e o indicador `reused`. Repetir o comando
  gera outro ID de execução, mesmo quando as três camadas reutilizam artefatos.
- `silver.completed` informa linhas de entrada, aceitas e em quarentena.
  `gold.completed` informa registros mantidos, quarentena e exclusões exatas.
  Na reutilização, as contagens vêm do artefato verificado. Somá-las como
  trabalho novo duplicaria os totais.
- Em caso de erro, procure a primeira camada com evento `.failed`. A mesma
  exceção pode encerrar o pipeline e o comando. Conte a execução uma vez.
  Os eventos de recuperação identificam a tentativa ou tarefa interrompida
  pelo ID anterior. O ID de execução pertence à operação que detectou a interrupção.

## Rastrear uma requisição HTTP e uma tarefa na fila

Inicie o servidor local em outro terminal PowerShell. As opções do Uvicorn
reduzem as mensagens próprias do servidor. Siga o [exemplo de envio](api.pt-BR.md#processar-arquivos-localmente).

```powershell
$env:AEROFLOW_LOG_LEVEL = "INFO"
$env:AEROFLOW_BATCH = $null
$env:AEROFLOW_DATA_ROOT = "data"
uv run --locked --quiet uvicorn aeroflow.api:create_app --factory --host 127.0.0.1 --no-access-log --log-level warning
```

1. Leia o cabeçalho de resposta `X-Execution-ID` gerado pelo servidor. Use-o
   para localizar `http.completed` ou `http.failed`, com status e duração.
   Uma resposta 4xx tratada conclui a troca HTTP. Uma resposta 5xx gera um
   evento de falha. A rota aparece como modelo ou fica nula antes do roteamento.
2. Para `POST /files`, relacione `file.uploaded` a `source.selected` pelo
   `file_id`. O envio já publicou Bronze.
3. Para `POST /jobs`, relacione `job.queued` a `job.started` pelo `job_id`.
   O worker inicia uma execução própria. Seus eventos de Silver e Gold incluem
   o ID da tarefa. O evento `job.completed` informa o `batch_id` em caso de sucesso.
4. Procure esse ID de lote em `batch.selected` para investigar uma consulta
   analítica posterior. Cada requisição, inclusive de acompanhamento de status,
   tem seu próprio ID de execução.

## Controlar o nível de detalhe e a retenção

Por padrão, a CLI mantém os diagnósticos de texto habituais. A API e a biblioteca
Python registram avisos e erros. Escolha `ERROR`, `WARNING`, `INFO` ou `DEBUG`.
O nível de depuração também mostra o início das requisições e as consultas
individuais de status de tarefas. Restaure o padrão com `$env:AEROFLOW_LOG_LEVEL = $null`.

Os eventos do AeroFlow omitem linhas brutas, nomes de arquivo, caminhos locais,
parâmetros de URL e mensagens de exceção. O interpretador de argumentos, o uv e
o Uvicorn têm diagnósticos próprios. Mantenha as saídas capturadas em local
privado. A aplicação não cria arquivos de log nem persiste IDs de execução em
SQLite. Para investigar uma execução anterior pelo ID, guarde os logs junto
aos [históricos e manifestos existentes](pipeline.pt-BR.md#armazenamento-e-identificadores).
