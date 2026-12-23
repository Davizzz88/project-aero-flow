<p align="center"><a href="../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="cli.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Guia de linha de comando do AeroFlow

Na raiz do projeto, execute `uv sync --locked` uma vez. Use `uv run aeroflow`
ou `uv run python -m aeroflow`. Para listar os comandos, execute
`uv run aeroflow --help`. Consulte as opções de consulta com
`uv run aeroflow report --help` e confira a versão instalada com
`uv run aeroflow --version`.

Os comandos `ingest`, `gold` e `pipeline` registram os artefatos publicados em
`<data-root>/catalog.sqlite3`. Configure `AEROFLOW_DATA_ROOT` na [API](api.pt-BR.md)
para apontar para a mesma raiz e acessar os novos arquivos e lotes imediatamente.
A CLI usa `--data-root` (por padrão, `data`) independentemente da configuração
do servidor. A CLI executa os comandos de forma síncrona. Apenas as solicitações
HTTP de processamento criam entradas na fila.

## Criar um lote

Substitua os caminhos de exemplo pelos dos arquivos locais. Extraia os CSVs
antes de usar `pipeline`. Todos os comandos de escrita aceitam `--data-root`,
cujo valor padrão é `data`. Cada etapa usa seu próprio subdiretório nessa raiz.

```powershell
$result = uv run aeroflow pipeline --source july.csv --description "BTS July" --source august.csv --description "BTS August" --data-root data/example | ConvertFrom-Json
uv run aeroflow report --batch $result.gold --group-by month
```

Repita `--source` para cada arquivo. Informe uma descrição por arquivo na mesma
ordem ou omita todas para registrar apenas o nome local de cada arquivo.
Descreva a procedência com precisão e evite incluir informações sigilosas.
O pipeline retorna em `sources` os caminhos de Bronze e Silver na ordem de
entrada e em `gold` o caminho do lote consolidado. Se uma etapa falhar, as
anteriores já concluídas ficam disponíveis para uma nova tentativa.

Para executar cada etapa separadamente, use os comandos abaixo.

```powershell
$b = uv run aeroflow ingest --source july.csv --description "BTS July" | ConvertFrom-Json
$s = uv run aeroflow silver --bronze $b.bronze | ConvertFrom-Json
$g = uv run aeroflow gold --pair $b.bronze $s.silver | ConvertFrom-Json
uv run aeroflow audit --batch $g.gold
```

Repita `--pair BRONZE SILVER` para selecionar várias fontes em `gold`.
As [regras de seleção de Gold](gold-contract.pt-BR.md) também valem para `pipeline`.

## Consultar um lote existente

`report`, `audit` e `benchmark` exigem o diretório de um lote verificado.
Informe `--batch` ou defina `AEROFLOW_BATCH` no terminal atual. A opção da
linha de comando tem prioridade. A CLI não seleciona automaticamente o
diretório mais recente.

Com o resultado do pipeline acima, execute os comandos no PowerShell.

```powershell
uv run aeroflow report --batch $result.gold --group-by airline --rank departure_delay --minimum-denominator 100
uv run aeroflow audit --batch $result.gold
uv run aeroflow benchmark --batch $result.gold --group-by airline --repeat 3
```

Para a [validação trimestral](multi-month-validation.pt-BR.md), defina `$quarter`
como o diretório do lote de três meses e inclua todos os meses esperados.

```powershell
uv run aeroflow audit --batch $quarter --month 2026-07 --month 2026-08 --month 2026-09 --airport-lookup data/bts-2026/airport-lookup
```

## Relatórios, auditorias e tempos de execução

- `report` retorna um array JSON. Omita `--group-by` para obter o resumo geral.
  Repita a opção para agrupar por várias dimensões. Para rotas com sentido
  definido, use `--group-by origin_id --group-by destination_id`. Combine
  `--group-by airport_id` com `--airport-role origin` ou `--airport-role destination`.
- `--start-date` e `--end-date` incluem as duas datas de voo no intervalo e usam
  o formato YYYY-MM-DD. Filtre pela companhia que reportou o voo e pelos IDs dos
  aeroportos com `--airline`, `--origin-id` e `--destination-id`. As taxas são
  frações. Uma taxa indefinida aparece como `null` em JSON. A classificação
  considera o resultado inteiro.
- `audit` retorna as contagens de qualidade por fonte e no total. Para a
  verificação mensal, forneça a lista completa de meses esperados com
  `--month YYYY-MM` e a tabela de aeroportos do BTS com `--airport-lookup`.
  A saída mostra as ocorrências detectadas.
- `benchmark` aceita os mesmos agrupamentos e filtros de `report`. Mede uma
  abertura de sessão Gold verificada e repete a consulta nessa sessão.
  Os tempos são em segundos. A mediana considera apenas as consultas.
  A medição exclui a ingestão e a preparação de Silver e Gold.

## Acompanhamento automático

Em um terminal interativo, `pipeline`, `ingest`, `silver` e `gold` mostram o
progresso e o resumo final em stderr. O redirecionamento de stderr desativa
essa exibição. O resultado JSON original permanece em stdout. Ao definir um
nível de log, stderr passa a receber eventos estruturados. O arquivo padrão
fica em `<data-root>/logs/aeroflow.jsonl`.

Os comandos opcionais abaixo consultam o catálogo existente sem processar
arquivos nem iniciar a API. O histórico começa pelas execuções mais recentes.
O limite padrão é 50 e o máximo é 1.000. O deslocamento começa em zero.

```powershell
uv run --locked --quiet aeroflow metrics --data-root data
$runs = uv run --locked --quiet aeroflow history --data-root data --limit 10 --offset 0 | ConvertFrom-Json
if ($runs) { uv run --locked --quiet aeroflow execution $runs[0].execution_id --data-root data }
```

Consulte [observabilidade](observability.pt-BR.md) para entender os avisos,
a retenção e as métricas HTTP.

## Automação com scripts

Defina `AEROFLOW_LOG_LEVEL=INFO` para receber [eventos estruturados em stderr](observability.pt-BR.md).
Mantenha stderr separado ao encaminhar stdout para um leitor de JSON.

Em caso de sucesso, cada comando de dados escreve um valor JSON em stdout.
As datas seguem o formato ISO e os caminhos são strings. Os erros vão para
stderr. O código de saída 0 indica sucesso, 1 indica falha de processamento
e 2 indica argumentos inválidos. No PowerShell, confira `$LASTEXITCODE` antes
de usar a saída de outro comando.

---

[API](api.pt-BR.md) · [Pipeline](pipeline.pt-BR.md) · [Gold](gold-contract.pt-BR.md) · [Validação trimestral](multi-month-validation.pt-BR.md)
