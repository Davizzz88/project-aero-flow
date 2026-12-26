<p align="center"><img src="docs/assets/banner.pt-BR.svg" alt="AeroFlow Intelligence · Benchmark do BTS de 2025 com 7.001.619 registros, 14 companhias e 6.938 rotas direcionais. Carga sequencial em 7 min 01 s." width="100%"></p>

<p align="center">
  <img src="docs/assets/stack.svg" alt="Python 3.14 · FastAPI · DuckDB · SQLite · Apache Parquet" width="585">
  <a href="https://github.com/Davizzz88/project-aero-flow/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush"><img src="https://github.com/Davizzz88/project-aero-flow/actions/workflows/ci.yml/badge.svg?branch=main&amp;event=push" alt="Status da CI na main"></a>
</p>

<p align="center"><a href="README.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

**Quais companhias e rotas concentram os atrasos?** O AeroFlow Intelligence
processa os CSVs históricos do [Bureau of Transportation Statistics (BTS)](https://www.transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ)
e calcula taxas de atraso, cancelamento e desvio. Você pode rastrear cada
registro até a linha de origem e conferir o que entrou em cada cálculo.

<p align="center"><img src="docs/assets/flow.pt-BR.svg" alt="CLI, API REST e Python compartilham o pipeline. A Bronze preserva o CSV do BTS. A Silver valida e separa a quarentena. A Gold compara os campos originais e salva fatos e linhagem. O DuckDB gera os resultados para relatórios JSON. O SQLite registra as execuções. O pipeline emite logs e métricas." width="100%"></p>

## Benchmark de 2025

A [validação anual](docs/pt-BR/annual-benchmark.md#homologação-da-candidata-sequencial)
processou **7.001.619 registros** de 12 arquivos do BTS em **7 min 01 s**,
ante 2 h 32 min 16 s na mesma máquina. Os hashes dos 27 Parquets Silver e
Gold e os 6.965 resultados analíticos coincidiram. A carga sequencial atingiu
523 MiB de memória residente. Auditoria e consultas foram medidas separadamente.

## Resultados de julho a setembro de 2026

| Indicador | Registros | Base de cálculo | Taxa |
| --- | ---: | ---: | ---: |
| Atraso na partida | 469.335 | 1.777.918 | 26,40% |
| Atraso na chegada | 461.930 | 1.769.836 | 26,10% |
| Cancelamento | 32.707 | 1.810.625 | 1,81% |
| Desvio | 8.082 | 1.810.625 | 0,45% |

Um atraso de **15 minutos** já entra no indicador. Um voo desviado pode
ter um horário de partida válido, mas não entra no cálculo de atraso na
chegada. A [validação trimestral](docs/pt-BR/multi-month-validation.md)
apresenta os CSVs de origem, os cálculos mensais e as verificações de qualidade.

## Início rápido

Instale o Python 3.14 e o [uv](https://docs.astral.sh/uv/). Na raiz do projeto,
execute os comandos abaixo no PowerShell.

```powershell
uv sync --locked
uv run aeroflow --help
```

Baixe um [arquivo mensal do BTS](docs/pt-BR/multi-month-validation.md#como-reproduzir-a-seleção)
e extraia o CSV. Ajuste `$source` para o caminho local. Use um sistema de
arquivos com suporte a links físicos, bloqueios e renomeações atômicas.

```powershell
$source = "path/to/flights.csv"
$result = uv run aeroflow pipeline --source $source --data-root data | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw "Pipeline failed" }
uv run aeroflow report --batch $result.gold --group-by airline
uv run aeroflow audit --batch $result.gold
```

O relatório mostra contagens, taxas e percentis por companhia. A auditoria
confere os registros aceitos, rejeitados e excluídos. A taxa vem como fração
no JSON. Quando o denominador é zero, a resposta traz `null`.

## Arquitetura e tecnologias

A **CLI** chama diretamente as funções Python. A **API REST** usa o mesmo
pipeline e permite acompanhar o processamento pela fila local. Ao configurar
a mesma pasta de dados, ambas acessam os mesmos arquivos e lotes.

| Componente | Função |
| --- | --- |
| Python e PyArrow | Preservar o CSV na Bronze, validar as linhas na Silver e consolidar a seleção na Gold. |
| Parquet e DuckDB | Armazenar dados tipados e consultar a linhagem para calcular os indicadores. |
| SQLite | Registrar arquivos, tarefas de processamento, lotes e tentativas de cada camada. |
| FastAPI e Pydantic | Receber arquivos, validar parâmetros e servir resultados em JSON. |

```text
src/aeroflow/
├── api/              Rotas HTTP e modelos de requisição e resposta
├── cli.py            Comandos de terminal
├── pipeline.py       Orquestração compartilhada dos lotes
├── jobs.py           Executor da fila local
├── infrastructure/   Catálogo, diários de execução e checksums
├── ingestion/        Extração de arquivos e publicação na Bronze
├── validation/       Regras da Silver e quarentena
└── gold/             Deduplicação, consultas e auditorias
```

## Documentação

| Quero… | Guia |
| --- | --- |
| Entender as escolhas técnicas | [Decisões de arquitetura](docs/pt-BR/architecture-decisions.md) |
| Explorar o fluxo e os arquivos locais | [Mapa interativo](docs/html/fluxo-de-dados.html) · Abra o HTML com a pasta [docs/html](docs/html) completa no seu computador |
| Entender a ingestão, a Silver e a recuperação | [Pipeline e contratos de dados](docs/pt-BR/pipeline.md) |
| Processar, consultar ou medir tempos pelo terminal | [CLI](docs/pt-BR/cli.md) |
| Enviar arquivos, acompanhar tarefas ou consultar lotes | [API REST](docs/pt-BR/api.md) |
| Interpretar taxas, exclusões, quantis e classificações | [Contrato analítico de Gold](docs/pt-BR/gold-contract.md) |
| Reproduzir a auditoria com três meses | [Validação trimestral](docs/pt-BR/multi-month-validation.md) |
| Medir o pipeline com doze arquivos mensais | [Benchmark anual](docs/pt-BR/annual-benchmark.md) |
| Rastrear uma requisição e acompanhar uma tarefa entre as camadas | [Logs, progresso e métricas operacionais](docs/pt-BR/observability.md) |
| Reproduzir os checks e investigar falhas | [Integração contínua](docs/pt-BR/ci.md) |

> [!IMPORTANT]
> A [API local](docs/pt-BR/api.md#processar-arquivos-localmente) é de uso individual e não exige autenticação.
> Mantenha o servidor em `127.0.0.1`.

## Testes e qualidade

A cada Pull Request para `main`, a CI verifica o código, executa os testes
no Ubuntu e no Windows e valida o pacote instalado. A suíte usa dados
sintéticos e dispensa o download de arquivos do BTS.

```shell
uv run --locked python scripts/run_pytest.py -q -rs
```

Consulte o [guia de CI](docs/pt-BR/ci.md) para reproduzir os quatro checks,
localizar os logs e entender o que bloqueia um merge.

Mantenha os dados, artefatos gerados, logs e configurações locais fora do
Git. A pasta padrão `data/` está no `.gitignore`. Confira outros destinos
de dados e exportações antes de compartilhar alterações.
