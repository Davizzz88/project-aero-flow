<p align="center"><a href="../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="observability.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Logs, progresso e métricas operacionais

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

## Acompanhar o progresso da tarefa

Consulte `GET /api/v1/jobs/{job_id}` periodicamente. O corpo da resposta
traz o `execution_id` do worker. O cabeçalho identifica a própria consulta.
Antes do início do acompanhamento e para tarefas antigas, `execution_id` e
`progress` são nulos. Durante o processamento, consulte os campos de `progress`.

| Campo | Significado |
| --- | --- |
| `current_source` | Posição na seleção durante Silver, contando a partir de 1. Nas demais etapas, o valor é nulo |
| `completed_sources`, `total_sources` | Seleções concluídas em Silver, incluindo reutilizações, e quantidade enviada |
| `processed_rows`, `quarantine_rows` | Linhas novas processadas por Silver e quantas delas foram para a quarentena |
| `reused_rows` | Linhas de resultados Silver verificados e reutilizados na seleção |
| `gold_processed_rows` | Linhas lidas na construção de um novo lote Gold, contadas separadamente |
| `elapsed_seconds` | Tempo desde o início do processamento, sem a espera na fila. Uma saída abrupta pode deixar a duração desconhecida |

As contagens intermediárias são atualizadas ao gravar blocos ou concluir fontes,
no máximo uma vez por segundo por etapa. O término de cada etapa grava os totais
imediatamente. Por exemplo, selecionar duas vezes o mesmo arquivo novo de 100
linhas conclui duas fontes. Silver processa 100 linhas e reutiliza 100. Gold lê
as 100 linhas da fonte uma única vez. Aguarde `status=completed` para consultar o lote.

## Consultar o histórico local

Ao abrir o catálogo, o AeroFlow cria as tabelas `executions` e `execution_stages`
em `<data-root>/catalog.sqlite3`. Os arquivos, lotes, tarefas e
[históricos das camadas](pipeline.pt-BR.md#armazenamento-e-identificadores)
existentes permanecem intactos. Mesmo com os logs desativados, o catálogo
guarda resumos das novas execuções de etapas e do pipeline pela CLI, do pipeline
em Python, dos envios que chegam a Bronze e das tarefas do worker. Ao iniciar,
o worker identifica tarefas interrompidas. Uma nova execução ou a inicialização
do worker verifica os bloqueios locais antes de marcar outras execuções como
interrompidas.

Use a mesma raiz de dados da CLI ou da API. Execute este exemplo em Python
no ambiente do projeto.

```python
from pathlib import Path
from aeroflow.infrastructure.catalog import Catalog

store = Catalog(Path("data")).operations
print(store.metrics())
for run in store.history(limit=5):
    print(run, store.stages(run["execution_id"]))
```

O resumo agrupa quantidades e durações médias por tipo e status da execução.
As métricas da fila incluem quantidade de tarefas, espera média até o início e
duração média. As métricas de cada etapa separam artefatos novos e reutilizados.
Bronze informa o volume em bytes. Para novos processamentos bem-sucedidos, a
vazão divide o total de linhas de entrada pelo total de segundos da etapa.
A taxa de quarentena divide as linhas em quarentena pelas linhas de entrada.
Taxas indisponíveis são nulas. Etapas interrompidas ou com falha podem ter
contagens parciais.

Na API em execução, `app.state.http_metrics.snapshot()` retorna quantidades
de requisições, respostas 4xx e 5xx, latência média e p95 em segundos por
método e modelo de rota. O p95 usa as últimas 1.024 durações de cada grupo,
quando disponíveis. As estatísticas são zeradas ao reiniciar a aplicação.
Consultar o progresso não adiciona registros ao catálogo.

## Controlar o nível de detalhe e a retenção

Por padrão, a CLI mantém os diagnósticos de texto habituais. A API e a biblioteca
Python registram avisos e erros. Escolha `ERROR`, `WARNING`, `INFO` ou `DEBUG`.
O nível de depuração também mostra o início das requisições e as consultas
individuais de status de tarefas. Restaure o padrão com `$env:AEROFLOW_LOG_LEVEL = $null`.

Os eventos do AeroFlow omitem linhas brutas, nomes de arquivo, caminhos locais,
parâmetros de URL e mensagens de exceção. O interpretador de argumentos, o uv e
o Uvicorn têm diagnósticos próprios. Mantenha as saídas capturadas em local
privado. A gravação em arquivo é opcional. Defina
`$env:AEROFLOW_LOG_DIR = "data/logs"` antes de iniciar para gravar em
`data/logs/aeroflow.jsonl`. O nível padrão do arquivo é INFO e pode ser
alterado com `AEROFLOW_LOG_LEVEL`. O AeroFlow faz a rotação ao atingir 5 MiB
e mantém três cópias anteriores. Se o diretório de logs estiver indisponível,
o processamento continua. Desative com `$env:AEROFLOW_LOG_DIR = $null`.
A rotação preserva o histórico do catálogo.
