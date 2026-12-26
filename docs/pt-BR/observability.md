<p align="center"><a href="../../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="../en/observability.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Logs, progresso e métricas operacionais

Execute o pipeline como de costume. O AeroFlow salva o histórico e os eventos
estruturados automaticamente. A CLI interativa mostra o progresso e o resumo
final em **stderr**. Os resultados continuam em **stdout**. A API inclui o mesmo
resumo na resposta da tarefa. Cada evento inclui data e hora em UTC, nível,
nome e `execution_id`.

## Acompanhar um pipeline local

Para depurar, defina `AEROFLOW_LOG_LEVEL=INFO` para receber eventos JSON em
stderr. Use o PowerShell 7 na raiz do projeto e substitua o caminho pelo de
um CSV local. O redirecionamento substitui `pipeline.log` no diretório atual.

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

Quando os índices da Silver migram para SQLite, o evento `silver.index_spill`
registra o gatilho (`rows` ou `rss`), as linhas já processadas e o RSS em bytes.
Fontes mantidas em memória e lotes reutilizados não geram esse evento.

Ao concluir a deduplicação de um lote novo, a Gold emite `gold.deduplication`.
O campo `index` mostra o caminho direto (`direct`) ou o índice compacto
(`compact`). O campo `decision` indica datas disjuntas (`disjoint`), data
compartilhada (`shared_date`), duplicata interna (`internal_duplicate`) ou
evidência insuficiente (`incomplete`). O evento registra o tempo da verificação,
as datas distintas, os pares com sobreposição, as comparações e os bytes
gravados e lidos no arquivo auxiliar. Reutilizar um lote dispensa essa decisão.

## Rastrear uma requisição HTTP e uma tarefa na fila

Inicie o servidor local em outro terminal PowerShell. As opções do Uvicorn
reduzem as mensagens próprias do servidor. Siga o [exemplo de envio](api.md#processar-arquivos-localmente).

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

## Interpretar o resumo

Nas tarefas acompanhadas, `summary` fica nulo até o fim do processamento.
As contagens vêm de Gold e incluem resultados verificados e reutilizados.
`accepted_rows` exclui a quarentena. `retained_rows` também exclui duplicatas
exatas. `reused_stages` conta as tentativas de etapa que reutilizaram dados.
Falhas e interrupções podem deixar os totais nulos. Consulte `progress` para
ver o último avanço registrado e `error` para saber como proceder.

| Código em `summary.alerts` | Significado |
| --- | --- |
| `quarantine` | Pelo menos uma linha foi para a quarentena. Confira a qualidade por fonte. |
| `high_quarantine` | Uma nova etapa teve taxa de quarentena acima do padrão histórico. |
| `slow_processing` | Uma nova etapa levou mais tempo por linha que o padrão histórico. |
| `failed`, `interrupted` | Verifique a última etapa e o ID da execução antes de tentar novamente. |

Os dois alertas históricos comparam cada novo processamento de Silver ou Gold
com até 20 processamentos anteriores bem-sucedidos da mesma camada. A comparação
exclui reutilizações e a execução atual. O volume de entrada deve ficar entre
metade e o dobro do atual. Com pelo menos cinco amostras, valores acima do
terceiro quartil mais três intervalos interquartis geram um aviso. A comparação
de tempo exige alguma variação nas durações anteriores. Esses avisos ficam em
`execution_alerts` e não provocam descarte de linhas.

## Consultar o histórico local

Ao abrir o catálogo, o AeroFlow cria as tabelas `executions` e `execution_stages`
em `<data-root>/catalog.sqlite3`. Os arquivos, lotes, tarefas e
[históricos das camadas](pipeline.md#armazenamento-e-identificadores)
existentes permanecem intactos. Mesmo com os logs desativados, o catálogo
guarda resumos das novas execuções de etapas e do pipeline pela CLI, do pipeline
em Python, dos envios que chegam a Bronze e das tarefas do worker. Ao iniciar,
o worker identifica tarefas interrompidas. Uma nova execução ou a inicialização
do worker verifica os bloqueios locais antes de marcar outras execuções como
interrompidas.

Consulte o histórico, os detalhes das etapas e as métricas pelos
[comandos de diagnóstico](cli.md#acompanhamento-automático) ou pelos
[endpoints da API](api.md#endpoints-de-leitura). O exemplo em Python
abaixo usa a mesma raiz de dados.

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
privado. Com uma raiz de dados gravável, os eventos vão por padrão para
`<data-root>/logs/aeroflow.jsonl`. O modo somente leitura não cria um arquivo
padrão. O nível padrão do arquivo é INFO e pode ser alterado com
`AEROFLOW_LOG_LEVEL`. O AeroFlow faz a rotação ao atingir 5 MiB e mantém três
cópias anteriores. Se o arquivo estiver indisponível, o AeroFlow emite
`log.unavailable` em stderr e continua processando.
Defina `$env:AEROFLOW_LOG_DIR = "outros/logs"` para alterar o destino,
`$env:AEROFLOW_LOG_DIR = "off"` para desativar a gravação em arquivo ou
`$env:AEROFLOW_LOG_DIR = $null` para restaurar o padrão. Essas configurações
e a rotação preservam o histórico do catálogo.
