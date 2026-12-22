<p align="center"><img src="docs/assets/banner.pt-BR.svg" alt="AeroFlow Intelligence · Análise de voos dos EUA · Julho a setembro de 2026 · 1.810.625 registros, 12 companhias e 6.263 rotas" width="100%"></p>

<p align="center"><img src="docs/assets/stack.svg" alt="Python 3.14 · FastAPI · DuckDB · SQLite · Apache Parquet" width="585"></p>

<p align="center"><a href="README.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

**Quais companhias e rotas concentram os atrasos?** O AeroFlow Intelligence
processa os CSVs históricos do [Bureau of Transportation Statistics (BTS)](https://www.transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ)
e calcula taxas de atraso, cancelamento e desvio. Você pode rastrear cada
registro até a linha de origem e conferir o que entrou em cada cálculo.

<p align="center"><img src="docs/assets/flow.pt-BR.svg" alt="Do CSV do BTS ao JSON via Bronze, Silver, Gold e DuckDB. A Gold também compara os campos originais. A Silver separa as rejeições." width="100%"></p>

## Resultados de julho a setembro de 2026

| Indicador | Registros | Base de cálculo | Taxa |
| --- | ---: | ---: | ---: |
| Atraso na partida | 469.335 | 1.777.918 | 26,40% |
| Atraso na chegada | 461.930 | 1.769.836 | 26,10% |
| Cancelamento | 32.707 | 1.810.625 | 1,81% |
| Desvio | 8.082 | 1.810.625 | 0,45% |

Um atraso de **15 minutos** já entra no indicador. Um voo desviado pode
ter um horário de partida válido, mas não entra no cálculo de atraso na
chegada. A [validação trimestral](docs/multi-month-validation.pt-BR.md)
apresenta os CSVs de origem, os cálculos mensais e as verificações de qualidade.

## Início rápido

Instale o Python 3.14 e o [uv](https://docs.astral.sh/uv/). Na raiz do projeto,
execute os comandos abaixo no PowerShell.

```powershell
uv sync --locked
uv run aeroflow --help
```

Baixe um [arquivo mensal do BTS](docs/multi-month-validation.pt-BR.md#como-reproduzir-a-seleção)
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
| Explorar o fluxo e os arquivos locais | [Mapa interativo](docs/fluxo-de-dados.html) · Baixe o HTML e abra no navegador |
| Entender a ingestão, a Silver e a recuperação | [Pipeline e contratos de dados](docs/pipeline.pt-BR.md) |
| Processar, consultar ou medir tempos pelo terminal | [CLI](docs/cli.pt-BR.md) |
| Enviar arquivos, acompanhar tarefas ou consultar lotes | [API REST](docs/api.pt-BR.md) |
| Interpretar taxas, exclusões, quantis e classificações | [Contrato analítico de Gold](docs/gold-contract.pt-BR.md) |
| Reproduzir a auditoria com três meses | [Validação trimestral](docs/multi-month-validation.pt-BR.md) |

> [!IMPORTANT]
> A [API local](docs/api.pt-BR.md#processar-arquivos-localmente) é de uso individual e não exige autenticação.
> Mantenha o servidor em `127.0.0.1`.

## Testes e qualidade

A suíte usa dados sintéticos e pode ser executada sem baixar arquivos do BTS.

```shell
uv run python scripts/run_pytest.py -q -rs
uv run ruff check src tests scripts
uv run ruff format --check src tests scripts
uv run mypy --strict --follow-imports=silent --ignore-missing-imports src scripts
```

O [executor de testes](scripts/run_pytest.py) substitui `.pytest-output/pytest.log`
e cria uma pasta por execução em `.pytest-runs/`. Ele rejeita a opção
`--basetemp` e informa falhas de limpeza. Uma interrupção abrupta pode
deixar arquivos temporários. O mypy cobre o código e os scripts, com
cobertura limitada dos tipos de bibliotecas externas.

Mantenha os dados, artefatos gerados, logs e configurações locais fora do
Git. A pasta padrão `data/` está no `.gitignore`. Confira outros destinos
de dados e exportações antes de compartilhar alterações.
