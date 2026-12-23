<p align="center"><a href="../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="api.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# API REST do AeroFlow

Envie CSVs, processe um ou vários meses em conjunto e consulte lotes Gold
verificados. O servidor local não tem autenticação nem isolamento entre
usuários. Execute um único worker do Uvicorn e mantenha o servidor na
interface de loopback.

Use o cabeçalho de resposta `X-Execution-ID` para localizar a requisição nos
[logs estruturados](observability.pt-BR.md). Acompanhe a tarefa na fila pelo `job_id`.

## Processar arquivos localmente

Use um diretório de dados local confiável com suporte a links físicos.
Na raiz do projeto, execute os comandos abaixo no PowerShell.

```powershell
uv sync --locked
$env:AEROFLOW_BATCH = $null
$env:AEROFLOW_DATA_ROOT = "data"
uv run uvicorn aeroflow.api:create_app --factory --host 127.0.0.1 --port 8000
```

Abra o [Swagger UI](http://127.0.0.1:8000/docs). Expanda cada operação,
clique em **Try it out**, informe os parâmetros e selecione **Execute**.
Todos os caminhos abaixo têm o prefixo `/api/v1`.

1. Em `POST /files`, selecione um CSV local no campo `file`. Copie o
   `file_id` retornado. Repita para cada mês adicional. Use `GET /files`
   ou `GET /files/{file_id}` para identificar pelo nome os arquivos já enviados.
2. Em `POST /jobs`, use o corpo abaixo e substitua os valores de exemplo pelos
   IDs reais dos arquivos. Para um único arquivo, deixe apenas um item no array.
3. Copie o `job_id` da resposta 202. Consulte `GET /jobs/{job_id}` até que
   `status` seja `completed`, `failed` ou `interrupted`. Em caso de falha ou
   interrupção, consulte as [instruções de recuperação](#contratos-de-entrada-e-execução).
   `GET /jobs` lista as solicitações mais recentes primeiro.
4. Se o processamento terminar com sucesso, informe o `batch_id` retornado em
   `GET /delays`, escolha `group_by=month` e execute. Experimente `GET /rankings`
   com `group_by=airline` e `metric=departure_delay` para o mesmo ID.
5. Depois de reiniciar o servidor, use `GET /batches` para encontrar os IDs
   existentes. As operações `GET /batches/{batch_id}` e `GET /batches/{batch_id}/files`
   mostram totais, IDs das fontes, nomes originais quando disponíveis e
   seleções repetidas. Cada lote novo fica visível imediatamente.

```json
{
  "file_ids": ["<july-file-id>", "<august-file-id>"]
}
```

### Contratos de entrada e execução

- Envie um CSV em UTF-8 por vez como formulário multipart. Use o cabeçalho
  original do BTS com todas as [colunas obrigatórias](../src/aeroflow/validation/profile.py)
  e pelo menos um registro. No envio, a API verifica o nome, o cabeçalho e a
  presença de dados. Durante o processamento, Silver valida cada linha por
  completo e separa os registros em quarentena.
- O limite padrão por arquivo é 512 MiB. Para alterá-lo, defina
  `AEROFLOW_MAX_UPLOAD_BYTES` como um inteiro positivo antes de iniciar o
  servidor. Há um limite separado para a requisição recebida, com 64 KiB
  adicionais para a estrutura multipart. Reserve espaço em disco para o
  arquivo temporário do envio e a cópia de preparação de Bronze.
- O ID do arquivo é o hash SHA-256 dos bytes originais. Um envio idêntico
  reutiliza o primeiro nome e ID. Selecione de 1 a 100 IDs por tarefa.
  O pipeline registra seleções repetidas na procedência e conta o mesmo
  conteúdo uma única vez.
- A API mantém a fila em `<data-root>/catalog.sqlite3`. Um worker processa
  as tarefas pendentes em ordem. Enquanto a tarefa está em `running`, o campo
  `current_stage` indica `silver` ou `gold`. O envio já publicou Bronze.
  Ao concluir a tarefa com sucesso, a API grava o ID do lote e a entrada no
  catálogo na mesma operação atômica.
- As duas consultas de tarefas retornam o `execution_id` do worker e o objeto
  `progress` assim que o acompanhamento começa. Ambos são nulos em tarefas
  pendentes ou anteriores à atualização. Em Silver, `progress.current_source`
  indica a posição em `file_ids`, contando a partir de 1. Todas as fontes podem
  estar concluídas enquanto Gold ainda processa o lote. Consulte
  [progresso e reutilização](observability.pt-BR.md#acompanhar-o-progresso-da-tarefa)
  para interpretar as contagens.
- O encerramento normal aguarda o processamento ativo. Após uma saída abrupta,
  na próxima inicialização o servidor marca as tarefas que estavam em execução
  como `interrupted` e retoma as pendentes. Verifique `current_stage` e `error`
  nas tarefas interrompidas ou com falha. Depois de resolver o problema, reenvie
  os IDs dos arquivos. O pipeline pode reutilizar artefatos verificados.
  Cada nova solicitação recebe um ID de tarefa próprio.
- Ao iniciar, o servidor indexa os arquivos Bronze verificados existentes e os
  lotes Gold atuais. As publicações da [CLI](cli.pt-BR.md) na mesma raiz
  aparecem imediatamente. Consulte o [guia do pipeline](pipeline.pt-BR.md)
  para entender o armazenamento, os identificadores e os registros por camada.
  Reserve vários GB livres ao processar vários meses. A
  [validação trimestral](multi-month-validation.pt-BR.md#validação-da-api-rest)
  registra o tempo de execução e o uso temporário de disco.

## Disponibilizar uma seleção existente em modo somente leitura

Na raiz do projeto, configure o diretório exato retornado pela CLI ou pelo
pipeline em Python. Neste exemplo, substitua o ID de exemplo pelo do seu lote.

```powershell
$env:AEROFLOW_DATA_ROOT = $null
$env:AEROFLOW_BATCH = "data/gold/<batch_id>-v2"
uv run uvicorn aeroflow.api:create_app --factory --host 127.0.0.1 --port 8000
```

Abra o [Swagger UI](http://127.0.0.1:8000/docs), o
[ReDoc](http://127.0.0.1:8000/redoc) ou o
[esquema OpenAPI](http://127.0.0.1:8000/openapi.json).
Em outro terminal PowerShell, experimente as requisições abaixo.

```powershell
$api = "http://127.0.0.1:8000/api/v1"
Invoke-RestMethod "$api/batches"
(Invoke-RestMethod "$api/delays?group_by=month").items | Format-Table month, records, cancelled, diverted
(Invoke-RestMethod "$api/airports?airport_role=origin&airline=AA&limit=5").items
(Invoke-RestMethod "$api/rankings?group_by=airline&metric=departure_delay&minimum_denominator=100").items | Format-Table rank, airline, departure_delay_rate
```

Pare o Uvicorn com Ctrl+C. Reinicie o servidor depois de alterar a seleção.
Definir as duas variáveis de ambiente ao mesmo tempo gera um erro. Sem
nenhuma delas, o servidor inicia em modo somente leitura com a seleção vazia.

## Endpoints de leitura

No modo com escrita, o dashboard pode consultar `GET /api/v1/jobs/{job_id}`
a cada dois segundos enquanto a tarefa estiver pendente ou em execução.
Pare ao atingir um estado final. A mesma resposta inclui `summary` com
totais, reutilização e códigos de alerta ao concluir o acompanhamento.
Em caso de sucesso, use `batch_id` nas análises. As consultas opcionais
abaixo usam o mesmo prefixo e exigem o modo com escrita.

| Caminho | Resultado | Opções |
| --- | --- | --- |
| `/executions` | Execuções mais recentes primeiro, incluindo as da CLI | `limit` de 1 a 1.000 (padrão 50), `offset` a partir de 0 |
| `/executions/{execution_id}` | Uma execução e suas tentativas por camada em ordem | 32 dígitos hexadecimais minúsculos |

Os dois modos oferecem as requisições GET abaixo em `/api/v1`.

| Caminho | Resultado | Opções |
| --- | --- | --- |
| `/health` | Indica se o processo está ativo, mesmo sem dados | Nenhuma |
| `/metrics` | Contadores HTTP e latência em `http`, agregados persistidos em `catalog` (nulo no modo somente leitura) | Nenhuma |
| `/batches` | IDs verificados, versões dos contratos, número de fontes e de linhas | Nenhuma |
| `/quality` | Totais do lote e qualidade por hash da fonte | Apenas `batch_id` |
| `/airports` | Indicadores por ID de aeroporto | Exige `airport_role=origin` ou `destination` |
| `/airlines` | Indicadores por companhia que reportou o voo | Filtros comuns |
| `/routes` | Indicadores por par ordenado de aeroportos | Filtros comuns |
| `/delays` | Indicadores e quantis de atraso | `group_by` aceita `overall` (padrão), `date`, `month`, `year`, `weekday` e `departure_hour` |
| `/rankings` | Grupos em ordem decrescente de taxa | Exige `group_by` e `metric` |

Os cinco últimos endpoints aceitam `start_date` e `end_date` inclusivos em
`YYYY-MM-DD`, o código exato da companhia em `airline`, IDs positivos em
`origin_id` e `destination_id` e um `batch_id` opcional. O destino é sempre
o programado. Cada mês é representado pelo primeiro dia.

Cada página inclui `batch_id`, `total` de grupos antes da paginação, `limit`
(de 1 a 100, padrão 50), `offset` (a partir de zero, padrão 0) e `items`.
O servidor calcula toda a agregação antes de paginar. Uma seleção vazia
retorna zero grupos ou uma linha com contagens zeradas para `overall`.
Taxas indefinidas aparecem como `null` em JSON. Consulte o
[contrato de Gold](gold-contract.pt-BR.md) para entender os denominadores,
as exclusões e os quantis.

Para classificações, escolha `group_by=airline`, `route` ou `airport`.
Informe `airport_role` apenas para aeroportos, quando é obrigatório.
A métrica pode ser `cancellation`, `diversion`, `departure_delay` ou
`arrival_delay`. O valor de `minimum_denominator` deve ser não negativo e
tem padrão 0. A classificação ocorre antes da paginação, preserva empates
(1, 1, 3) e deixa as taxas indefinidas no fim, com posição nula.

## Seleção de lotes e erros

O servidor aceita diretórios `<batch_id>-v2` produzidos pelo pipeline.
Cada ID tem 64 caracteres hexadecimais em minúsculas. O cliente só pode
selecionar IDs configurados no servidor. Para disponibilizar vários lotes
distintos, crie um módulo local como `local_api.py` com caminhos explícitos
e execute `uv run uvicorn local_api:app --host 127.0.0.1`.

```python
import os
from pathlib import Path

from aeroflow.api import create_app

app = create_app([Path(os.environ["JULY_BATCH"]), Path(os.environ["AUGUST_BATCH"])])
```

Com vários lotes, use um ID de `/batches` em `?batch_id=<id>` em cada
requisição de dados. Sem configuração, a lista fica vazia. Cada requisição
de dados verifica o lote selecionado e abre sua própria conexão DuckDB.
Mantenha os arquivos inalterados durante as consultas. A listagem verifica
todos os lotes configurados e falha se qualquer um estiver indisponível.

| Código HTTP | Significado |
| --- | --- |
| 403 | O navegador identificou uma escrita vinda de outro site ou origem. |
| 404 | ID de arquivo, tarefa, execução ou lote desconhecido. |
| 409 | A consulta exige o ID explícito do lote ou outra ingestão mantém o bloqueio de Bronze. |
| 413 | O arquivo ou a requisição excede o limite configurado. |
| 422 | Parâmetros de consulta, datas, papéis dos aeroportos ou paginação inválidos. |
| 503 | Armazenamento indisponível, nenhum lote configurado para a consulta ou falha na verificação de Gold. |

Os erros usam o campo JSON `detail`. Erros de validação indicam os campos
com problema. Erros de acesso aos dados omitem os caminhos do servidor.

---

[CLI](cli.pt-BR.md) · [Pipeline](pipeline.pt-BR.md) · [Gold](gold-contract.pt-BR.md) · [Validação trimestral](multi-month-validation.pt-BR.md)
