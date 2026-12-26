<p align="center"><a href="../../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="../en/annual-benchmark.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Benchmark anual · janeiro a dezembro de 2025

Os 12 arquivos do BTS somaram **7.001.619 registros** em 3.169.093.156 bytes.
Com a [configuração C](#validação-anual-da-configuração-c) integrada ao pipeline,
o tempo caiu de **2 h 32 min 16 s** para **15 min 30 s** na mesma máquina
(**89,82%**). O identificador do lote e os três Parquets da Gold permaneceram
idênticos.

A [Gold](../../src/aeroflow/gold/prepare.py) concentrou **91,69%** do tempo
na referência. Das 35.573 amostras do pipeline, 32.125 apontaram para a chamada
`seen.execute` em `_lineage_record` (**90,31% das amostras**). O banco temporário
atingiu **11,45 GB** antes de ser removido. A [investigação da Gold](#investigação-da-gold)
detalha o custo observado e as três alternativas testadas. O
[benchmark isolado](#benchmark-isolado-da-deduplicação) mede o custo adicional
da deduplicação. O comando `aeroflow benchmark` mede consultas em um lote pronto.

Os [ensaios de escala da Silver](#memória-escala-e-paralelismo) cobrem arquivos
grandes, migração para SQLite e a rodada anual com três processos de trabalho.

A [homologação da candidata sequencial](#homologação-da-candidata-sequencial)
levou **7 min 01 s**. O [diagnóstico final das consultas](#diagnóstico-final-das-consultas)
explica a verificação de unicidade adotada na aplicação.

**Como ler o histórico.** O pipeline atual usa a [Silver sequencial e a
verificação analítica](architecture-decisions.md#07--limitar-o-crescimento-dos-índices-da-silver).
Cada medição descreve a versão daquela etapa. Em particular, `production-01`
representava a Gold C antes das alterações da Silver. Repetir um comando
com o código atual mede a implementação atual. Para reproduzir versões
históricas, use a revisão correspondente e novas pastas de saída.

## Validação anual da configuração C

A referência A indexava cada linha no SQLite. O experimento C testou a escolha
por cobertura no processo do benchmark. A última coluna mede a
[implementação integrada](../../src/aeroflow/gold/dedup.py) pelo pipeline normal.
Cada rodada construiu 25 etapas em uma pasta nova e repetiu a seleção no mesmo processo.

| Medida | Referência A | Experimento C | C integrada |
| --- | ---: | ---: | ---: |
| Bronze | 5,98 s | 7,25 s | 6,57 s |
| Silver | 752,08 s | 777,80 s | 784,81 s |
| Gold | 8.377,06 s | 137,48 s | 137,50 s |
| **Pipeline completo** | **9.136,09 s** | **923,57 s** | **929,81 s** |
| Registros por segundo | 766 | 7.581 | 7.530 |
| CPU do processo | 1.653,56 s | 915,72 s | 919,11 s |
| Pico de RAM amostrado | 341,59 MB | 417,30 MB | 407,36 MB |
| Leituras do processo | 328,22 GB | 118,78 GB | 118,78 GB |
| Escritas do processo | 172,59 GB | 74,05 GB | 74,05 GB |
| Pico do SQLite temporário da Gold | 11,45 GB | 12.288 bytes | 0 bytes |
| Repetição com 25 etapas reutilizadas | 19,21 s | 15,14 s | 15,61 s |

**Caminho direto.** A verificação de cobertura levou 0,402 s dentro da Gold.
As 365 datas eram disjuntas entre fontes e a Silver não sinalizou cópias
internas. O experimento ainda criava um banco vazio. A versão integrada
dispensou tanto o banco quanto o arquivo auxiliar. Em relação à referência A, o tempo
da Gold caiu **98,36%** e o pico de memória do processo subiu **65,77 MB**.
A [Silver](#diagnóstico-da-silver) passou a ocupar **84,41%** do tempo total.
O [ensaio integrado da Silver](#ensaio-integrado-da-silver) mediu a próxima
otimização em uma rodada experimental de **6 min 43 s**.

**Equivalência.** A [comparação independente](../../scripts/compare_gold_years.py)
confirmou o mesmo lote, manifesto, hashes dos três Parquets e auditoria.
Também conferiu os resultados gerais e cada grupo de 12 meses, 14 companhias
e 6.938 rotas. Na versão integrada, as medianas das consultas foram 5,05 s,
7,30 s, 9,79 s e 12,13 s, respectivamente.

**Controle com cópias.** Geramos dois pares de CSVs de 10.000 registros por par
com [make_fixture](../../scripts/benchmark_gold_dedup.py). Com 10% e 100% de
sobreposição, a Gold integrada escolheu o índice compacto e excluiu 500 e
5.000 cópias, respectivamente. Manifestos, hashes, qualidade e indicadores
coincidiram com a referência. Os [testes](../../tests/test_benchmark_year.py)
cobrem também quarentena, interrupção e reutilização.

**Limites.** Cada coluna representa uma rodada em uma data ou horário diferente
no mesmo ambiente. A leitura e a publicação locais entram no tempo total.
A auditoria (13,51 s na versão integrada) e as consultas foram medidas à parte.
A repetição reutilizou as 25 etapas sem refazer a decisão. O ano de 2025
não mede o custo do índice compacto em escala anual com sobreposição.

Para comparar a [rodada integrada](#como-reproduzir-a-rodada) com a referência,
use uma saída histórica de A em `annual-01`. Para recriá-la, execute o mesmo
comando anual em uma cópia separada do commit `9d408be`, com os mesmos CSVs,
ambiente e caminho de saída `annual-01` em vez de `production-01`. Na versão
atual, duas execuções do script anual usam C.

```powershell
uv run --locked python -m scripts.compare_gold_years --reference data/bts-2025/annual-01 --candidate data/bts-2025/production-01 --output data/bts-2025/production-01/comparison.json
```

## Como interpretar os experimentos

Na [comparação das três configurações](#comparação-das-três-configurações),
o índice compacto reduziu o tempo em todos os pares com cópias. Em 2025, a
cobertura sozinha dispensou o índice. A
[decisão de arquitetura](architecture-decisions.md#06--deduplicação-da-gold)
registra os critérios para preservar o contrato atual.

| Pergunta | Evidência | Limite |
| --- | --- | --- |
| [Podemos dispensar o índice?](#alternativa-6--cobertura-temporal) | Sim nos três cenários com datas disjuntas. A redução do tempo mediano variou de 86,6% a 92,4%. | Nos oito cenários com cópias, o teste voltou ao SQLite original. |
| [E quando precisamos comparar linhas?](#alternativa-3--índice-compacto-com-confirmação-exata) | O índice compacto reduziu o tempo mediano entre 29,0% e 54,9% nos oito cenários com cópias. | O arquivo auxiliar exige espaço e releituras. As amostras com cópias chegaram a 100 mil entradas. |
| [Podemos reaproveitar meses?](#alternativa-7--gold-incremental) | Adicionar dezembro reduziu o tempo mediano de 16,905 s para 1,403 s ao reaproveitar 11 partições. | A reconstrução de referência também usou partições. A medição exclui a publicação da Gold v2. |

As faixas da tabela comparam medianas de três pares por cenário, cada uma com
a sua referência SQLite. Os experimentos de deduplicação usaram os mesmos CSVs
em rodadas distintas. Cada lote segue apenas um dos dois caminhos.
Os ganhos não se somam e não permitem prever a duração do pipeline completo.
O lote anual não contém cópias e, sozinho, não exercita o índice compacto
na configuração C.

## O que a medição abrange

O [script de benchmark](../../scripts/benchmark_year.py) chama `run_pipeline_many`
com doze CSVs locais em ordem cronológica. A primeira execução cria uma raiz de
dados. A segunda repete a seleção na mesma pasta e no mesmo processo Python.
O cache do sistema operacional permanece ativo. O cronômetro de cada execução
inclui Bronze, Silver, Gold e registro no catálogo. Download, extração, início do
interpretador, auditoria e consultas analíticas ficam fora desse intervalo.

### Tempo e recursos

A referência de 24 de dezembro de 2026 usou o pipeline de `be5d06a` em Windows 11,
Ryzen 5 5600 (6 núcleos, 12 processadores lógicos), 16 GB de RAM e SSD NVMe.
Python 3.14.2, PyArrow 26.0.1, DuckDB 2.0.1, pandas 3.1.2 e psutil 7.2.2.
As unidades de armazenamento são decimais.

| Medida | Primeira execução | Repetição |
| --- | ---: | ---: |
| Bronze, 12 fontes | 5,98 s | 10,60 s |
| Silver, 12 fontes | 752,08 s | 3,67 s |
| Gold, 1 lote | 8.377,06 s | 3,40 s |
| Pipeline completo, incluindo orquestração | 9.136,09 s | 19,21 s |
| CPU do processo | 1.653,56 s | 14,45 s |
| Pico de RSS amostrado durante o pipeline | 341,59 MB | 224,43 MB |
| Leitura do processo | 328,22 GB | 21,58 GB |
| Escrita do processo | 172,59 GB | 3,17 GB |
| Etapas reutilizadas | 0 de 25 | 25 de 25 |

O processamento inicial fez em média 766 registros/s. O arquivo temporário
SQLite da Silver chegou a 153,08 MB. Ao final, os diretórios de Bronze, Silver e
Gold ocupavam respectivamente 3,17 GB, 617,36 MB e 1,31 GB, além dos arquivos de
origem e do catálogo. A repetição ainda lê e verifica dados. Na Bronze, o
pipeline prepara uma cópia e calcula o hash mesmo ao reconhecer uma fonte já
publicada. O tempo dessa camada aumentou na segunda passagem.

Nessa rodada, uma observação adicional do progresso no catálogo e do arquivo
`seen.sqlite3` mostrou uma queda no ritmo da Gold. Entre 1.450.000 e 2.435.000
linhas, o processamento atingiu 1.037 linhas/s e o banco cresceu de 2,38 para
3,98 GB. Entre 5.945.000 e 6.965.000 linhas, foram 598 linhas/s e o banco cresceu
de 9,73 para 11,39 GB. A queda de aproximadamente 42% entre as duas janelas
justifica investigar como o custo por linha varia com o tamanho do índice.

### Investigação da Gold

Em 2025, todas as 7.001.619 linhas aceitas passaram pelo `INSERT OR IGNORE`.
Cada uma gerou uma entrada nova. A consulta adicional para localizar a cópia
mantida só ocorre quando a inserção encontra uma duplicata. Esse caminho
ficou sem uso na rodada anual. A leitura de `lineage.parquet` confirmou que
cada registro aponta para sua própria fonte e posição.

Para medir o espaço ocupado pela chave, reproduzimos a tabela `seen` em memória
com SQLite 3.50.4. Seguimos a ordem de hash das fontes no manifesto Gold e
passamos as primeiras 1.000 linhas de cada arquivo por `_lineage_record`.
O JSON com os 110 campos originais, alinhados pelo nome da coluna, ocupou
em média 588 bytes por linha. A chave primária `(hash, raw)` inclui esse texto
inteiro, que também fica na tabela.

| Estrutura na amostra de 12.000 linhas | Páginas de 4.096 bytes | Bytes alocados |
| --- | ---: | ---: |
| Tabela `seen` | 2.395 | 9.809.920 |
| Índice único `sqlite_autoindex_seen_1` | 2.397 | 9.818.112 |
| Catálogo `sqlite_schema` | 1 | 4.096 |

Usamos `dbstat` via APSW 3.55.0.0 para somar `pgsize` por estrutura na cópia
serializada do banco em memória. O índice ocupou metade dessa amostra.
A distribuição interna do banco anual já removido é desconhecida. A amostragem
da pilha de chamadas também não separa tempo de CPU, cache e espera por E/S
dentro de `seen.execute`. O teste abaixo estima o custo adicional de usar o índice.

#### Benchmark isolado da deduplicação

O [benchmark isolado](../../scripts/benchmark_gold_dedup.py) chama a função
`lineage_record` usada na Gold. Cada par lê os mesmos dois CSVs derivados,
ordena os campos pelo cabeçalho, serializa os valores, calcula o SHA-256 e
verifica a linhagem linha a linha. O registro Silver é representado apenas
pelo hash da fonte e pela posição da linha.

- **Controle.** O controle trata cada linha como nova, sem
  acessar o SQLite. Isso mede o trabalho comum e mantém todas as linhas.
- **SQLite.** Cada repetição cria um banco vazio em disco com a chave
  original `(hash, raw)` da Gold. Para cada cópia, o teste confere o hash e a posição
  da ocorrência mantida com base nas posições conhecidas dos dois CSVs.

O cronômetro exclui a verificação do lote, a geração das entradas, a criação e
o fechamento do banco e a conferência final da contagem SQL. O teste não lê
Parquet durante a medição nem publica uma nova Gold. A ordem entre controle
e SQLite alterna a cada par. O cache do sistema permanece ativo.

**Sobreposição** é a fração de cada arquivo compartilhada com o outro. O fim
do primeiro CSV aparece no início do segundo, com as colunas em ordem inversa.
Com 100 mil entradas e 10% de sobreposição, cada arquivo tem 50 mil linhas e
5 mil são comuns. A Gold mantém 95 mil. Com 100% ainda mantém 50 mil.

| Entradas | Sobreposição | Retidas | Controle (s) | SQLite (s) | Adicional (s) | Banco (MB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10.000 | 0% | 10.000 | 0,168 | 0,436 | 0,268 | 16,41 |
| 10.000 | 1% | 9.950 | 0,164 | 0,423 | 0,260 | 16,29 |
| 10.000 | 10% | 9.500 | 0,169 | 0,416 | 0,245 | 15,56 |
| 10.000 | 50% | 7.500 | 0,167 | 0,369 | 0,203 | 12,30 |
| 10.000 | 100% | 5.000 | 0,165 | 0,328 | 0,160 | 8,18 |
| 100.000 | 0% | 100.000 | 1,626 | 6,147 | 4,521 | 163,75 |
| 100.000 | 1% | 99.500 | 1,640 | 6,271 | 4,631 | 162,85 |
| 100.000 | 10% | 95.000 | 1,643 | 6,054 | 4,411 | 155,43 |
| 100.000 | 50% | 75.000 | 1,662 | 5,609 | 3,947 | 122,79 |
| 100.000 | 100% | 50.000 | 1,648 | 4,924 | 3,277 | 81,82 |
| 500.000 | 0% | 500.000 | 8,221 | 34,764 | 26,546 | 818,36 |

Os tempos são medianas de três pares em segundos. O adicional é a mediana das
diferenças em cada par (SQLite menos controle), que pode diferir da subtração
das duas medianas. Inclui as consultas para recuperar a origem das cópias.
O tamanho lógico do SQLite em MB decimais usa `page_count × page_size` antes
de fechar o banco. Os tempos não representam a duração do pipeline completo.

Sem sobreposição, o custo adicional por linha passou de 26,8 µs com 10 mil
entradas para 53,1 µs com 500 mil. O controle ficou entre 16,3 e 16,8 µs por
linha nos três volumes. Essa diferença indica que a maior parte do aumento
por linha vem da etapa de indexação. A medição não isola o efeito do cache
do sistema nem permite projetar um ganho para o ano completo.

Como verificação independente, executamos o pipeline completo em três
amostras de 1.000 linhas com 0%, 10% e 100% de sobreposição. A Gold manteve
1.000, 950 e 500 registros. O arquivo e a posição da ocorrência mantida
coincidiram com o resultado esperado para todas as linhas.

**Como repetir.** Execute os comandos na raiz após `uv sync --locked`.
O primeiro usa três campos sintéticos para testar o funcionamento. Os outros
dois usam as 110 colunas das fontes Bronze do lote anual local. O script
verifica o lote e os arquivos Bronze, exige pelo menos duas fontes distintas
e recusa lotes com quarentena ou cópias excluídas para que a sobreposição
seja conhecida. Divide as fontes por ordem alternada de hash e intercala as
linhas de cada grupo. São amostras determinísticas, sem sorteio.

```powershell
uv run --locked python scripts/benchmark_gold_dedup.py --synthetic --output data/gold-dedup/demo

$id = "aa59b240dd85dd87f5e4fa33be742d5d8279f1a76195de083c48beff53364f0d"
$batch = "data/bts-2025/production-01/gold/$id-v2"
uv run --locked python scripts/benchmark_gold_dedup.py --batch $batch --rows 10000 100000 --overlap 0 1 10 50 100 --repeat 3 --output data/gold-dedup/bts-2025-01
uv run --locked python scripts/benchmark_gold_dedup.py --batch $batch --rows 500000 --overlap 0 --repeat 3 --output data/gold-dedup/bts-2025-500k
```

Escolha uma pasta de saída nova por comando. `--rows` soma os dois arquivos e
deve ser par. A porcentagem precisa resultar em um número inteiro de cópias.
O script remove os CSVs e bancos temporários. Preserva `environment.json` e um
`rows-<linhas>-overlap-<percentual>.json` por cenário concluído, com hashes,
medianas e medições individuais de tempo, CPU, linhas/s, E/S, tamanho lógico
e linhas retidas. Os contadores de E/S são do processo.

#### Alternativa 3 · Índice compacto com confirmação exata

O modo `--compact` mantém no SQLite um índice não exclusivo por hash.
A tabela guarda a origem da primeira ocorrência, a posição e o tamanho de
cada linha num arquivo temporário (`rows.bin`). O script grava uma única vez
o JSON canônico em UTF-8 de cada linha distinta. Para cada candidato com o
mesmo hash, lê os bytes correspondentes e só descarta a cópia se todos
coincidirem. Linhas distintas podem compartilhar a chave.

Repetimos os 11 cenários com os mesmos hashes de entrada. Cada cenário
alterna a ordem dos métodos em três pares. A economia é a mediana de
SQLite original menos compacto em cada par. O tempo inclui a descarga do buffer
do arquivo auxiliar. O espaço lógico do compacto soma o banco e esse arquivo,
sem os diários do SQLite. A última coluna mede os bytes lidos para confirmar
candidatos, inclusive em cache. Todos os tamanhos estão em MB decimais.

| Entradas | Sobreposição | Referência (s) | Compacto (s) | Economia (s) | Referência (MB) | Compacto (MB) | Releitura (MB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10.000 | 0% | 0,441 | 0,252 | 0,196 | 16,41 | 7,51 | 0,00 |
| 10.000 | 1% | 0,441 | 0,232 | 0,207 | 16,29 | 7,49 | 0,03 |
| 10.000 | 10% | 0,421 | 0,235 | 0,187 | 15,56 | 7,14 | 0,29 |
| 10.000 | 50% | 0,373 | 0,225 | 0,147 | 12,30 | 5,63 | 1,47 |
| 10.000 | 100% | 0,329 | 0,233 | 0,094 | 8,18 | 3,75 | 2,94 |
| 100.000 | 0% | 6,383 | 2,840 | 3,543 | 163,75 | 75,18 | 0,00 |
| 100.000 | 1% | 6,356 | 2,865 | 3,491 | 162,85 | 74,80 | 0,29 |
| 100.000 | 10% | 6,105 | 2,833 | 3,229 | 155,43 | 71,45 | 2,93 |
| 100.000 | 50% | 5,662 | 2,685 | 2,976 | 122,79 | 56,39 | 14,68 |
| 100.000 | 100% | 5,218 | 2,438 | 2,587 | 81,82 | 37,60 | 29,38 |
| 500.000 | 0% | 34,141 | 18,448 | 15,693 | 818,36 | 376,19 | 0,00 |

Com **500 mil linhas sem sobreposição**, a mediana do tempo caiu **46,0%**
e o espaço lógico diminuiu **54,0%**. O compacto usou 82,19 MB no SQLite
e 294,00 MB no arquivo auxiliar. Nesse cenário nenhuma confirmação exigiu
releitura. Com 100 mil linhas e sobreposição total, o teste confirmou 50 mil
cópias pelo conteúdo completo.

A origem e a posição de cada ocorrência mantida coincidiram nos 33 pares.
Também conferimos a linhagem contra a Gold em três amostras de 1.000 linhas
com 0%, 10% e 100% de sobreposição. Os [testes](../../tests/test_benchmark_gold_dedup.py)
forçam candidatos diferentes sob a mesma chave e verificam a rejeição de
leituras truncadas. O ganho se limita ao experimento isolado. O tempo anual com esse
índice ainda é desconhecido.

Para repetir, use o mesmo `$batch` definido acima e pastas novas. Os JSONs
registram `payload_comparisons`, `payload_read_bytes`, `payload_bytes` e
`storage_bytes`. O script remove o arquivo auxiliar ao fim de cada medição.

```powershell
uv run --locked python scripts/benchmark_gold_dedup.py --compact --batch $batch --rows 10000 100000 --overlap 0 1 10 50 100 --repeat 3 --output data/gold-dedup/compact-2025-01
uv run --locked python scripts/benchmark_gold_dedup.py --compact --batch $batch --rows 500000 --overlap 0 --repeat 3 --output data/gold-dedup/compact-2025-500k
```

#### Alternativa 6 · Cobertura temporal

Duas linhas idênticas têm a mesma `FlightDate`. O modo `--coverage` compara os
conjuntos de datas de cada fonte na Silver verificada. Só dispensa o índice
global quando os conjuntos são disjuntos e nenhuma fonte sinaliza cópias
internas, tanto no manifesto quanto em `is_exact_duplicate`. Nesse caso cada
linha mantém a própria origem, sem serialização, hash por linha ou SQLite.

Uma única data comum, um alerta de duplicata interna ou uma leitura incompleta
das datas ou dos indicadores exige a comparação exata da Gold em todo o lote.
Uma data em comum por si só nunca elimina registros. Falhas de integridade ou
de origem interrompem o teste. O benchmark exige entradas aceitas e distintas
no lote de referência para controlar as cópias que introduz nas amostras.

**Cobertura anual.** Em três leituras das colunas de data, duplicata e origem
dos 7.001.619 registros de 2025 por rodada, as medianas foram **0,425 s**
e **0,417 s**. Nenhum dos 66 pares de fontes compartilhou uma das 365
datas e nenhuma fonte sinalizou cópias internas. Conferimos separadamente
que os fatos e a linhagem da Gold existente preservam os valores, o arquivo
e a posição de cada linha Silver. A medição anual cobre apenas a decisão
após a verificação dos arquivos. O teste de ponta a ponta aparece na
[validação anual](#validação-anual-da-configuração-c).

**Comparação isolada.** Repetimos os 11 cenários com os mesmos CSVs dos
experimentos anteriores. Geramos e verificamos a Silver de cada par de CSVs
antes da medição. Os dois tempos incluem a leitura dos CSVs, a validação da
linhagem e a criação do banco quando necessário. A coluna de verificação
mostra em milissegundos a mediana da parcela do tempo da alternativa usada para decidir
o caminho. A última coluna é a mediana das três diferenças pareadas em
segundos (referência menos alternativa). Valores negativos indicam perda de tempo.

| Entradas | Sobreposição | Caminho | Verificação (ms) | Referência (s) | Alternativa (s) | Economia (s) |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 10.000 | 0% | Sem índice | 3,18 | 0,455 | 0,061 | 0,394 |
| 10.000 | 1% | SQLite | 3,57 | 0,459 | 0,468 | 0,011 |
| 10.000 | 10% | SQLite | 3,06 | 0,451 | 0,452 | -0,001 |
| 10.000 | 50% | SQLite | 2,75 | 0,397 | 0,394 | 0,002 |
| 10.000 | 100% | SQLite | 3,15 | 0,348 | 0,351 | -0,003 |
| 100.000 | 0% | Sem índice | 12,10 | 6,556 | 0,594 | 5,991 |
| 100.000 | 1% | SQLite | 14,05 | 6,613 | 6,776 | -0,321 |
| 100.000 | 10% | SQLite | 10,73 | 6,418 | 6,325 | 0,096 |
| 100.000 | 50% | SQLite | 11,56 | 5,892 | 6,144 | -0,148 |
| 100.000 | 100% | SQLite | 10,49 | 5,135 | 5,114 | 0,024 |
| 500.000 | 0% | Sem índice | 40,40 | 37,550 | 2,859 | 34,691 |

Com 500 mil entradas sem sobreposição, o tempo mediano caiu **92,4%** e o
teste dispensou os 818,36 MB do índice global. O espaço dos CSVs e da Silver
continua necessário. Nos oito cenários com cópias, o SQLite processou todas
as linhas e a diferença de tempo variou nos dois sentidos. As origens e as
posições mantidas coincidiram nos 33 pares. Os [testes](../../tests/test_benchmark_gold_dedup.py)
também cobrem datas compartilhadas sem cópias e cópias internas em fontes
com datas disjuntas.

Para repetir, use `$batch` definido acima e novas pastas. Consulte
`batch-coverage.json` para a cobertura do lote e `coverage.decision` e
`coverage_seconds` em cada medição da alternativa para a decisão e seu custo.

```powershell
uv run --locked python scripts/benchmark_gold_dedup.py --coverage --batch $batch --rows 10000 100000 --overlap 0 1 10 50 100 --repeat 3 --output data/gold-dedup/coverage-2025-01
uv run --locked python scripts/benchmark_gold_dedup.py --coverage --batch $batch --rows 500000 --overlap 0 --repeat 3 --output data/gold-dedup/coverage-2025-500k
```

#### Comparação das três configurações

O [benchmark combinado](../../scripts/benchmark_gold_combined.py) mede a mesma
leitura de CSV e conferência de linhagem com três estratégias.

- **A** usa o SQLite original em todas as linhas.
- **B** verifica a cobertura e usa o SQLite original se precisar comparar linhas.
- **C** faz a mesma verificação e usa o índice compacto com confirmação exata
  quando a comparação é necessária.

Reutilizamos os 11 cenários dos testes isolados e conferimos os hashes dos
CSVs. A ordem foi A/B/C, B/C/A e C/A/B em cada cenário. A tabela mostra
medianas de três execuções por configuração. As duas últimas colunas seguem
a ordem A/B/C e usam MB decimais.

| Entradas | Sobreposição | A (s) | B (s) | C (s) | Pico de RAM (MB) | Temporários (MB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10.000 | 0% | 0,463 | 0,064 | 0,063 | 100,6 / 102,4 / 102,5 | 16,4 / 0,0 / 0,0 |
| 10.000 | 1% | 0,460 | 0,468 | 0,263 | 100,6 / 106,0 / 105,8 | 16,3 / 16,3 / 7,5 |
| 10.000 | 10% | 0,452 | 0,505 | 0,275 | 100,6 / 106,2 / 105,1 | 15,6 / 15,6 / 7,2 |
| 10.000 | 50% | 0,404 | 0,416 | 0,276 | 100,4 / 106,2 / 104,6 | 12,3 / 12,3 / 5,6 |
| 10.000 | 100% | 0,351 | 0,365 | 0,266 | 100,4 / 106,0 / 104,1 | 8,2 / 8,2 / 3,8 |
| 100.000 | 0% | 6,616 | 0,586 | 0,581 | 100,5 / 118,2 / 118,5 | 163,8 / 0,0 / 0,0 |
| 100.000 | 1% | 6,571 | 6,614 | 3,473 | 100,9 / 120,4 / 121,3 | 162,9 / 162,9 / 74,8 |
| 100.000 | 10% | 6,562 | 6,810 | 3,218 | 100,6 / 121,2 / 121,3 | 155,4 / 155,4 / 71,5 |
| 100.000 | 50% | 5,985 | 5,937 | 2,924 | 100,4 / 121,3 / 121,0 | 122,8 / 122,8 / 56,4 |
| 100.000 | 100% | 5,339 | 5,194 | 2,643 | 100,6 / 121,0 / 121,2 | 81,8 / 81,8 / 37,6 |
| 500.000 | 0% | 37,197 | 2,950 | 2,934 | 100,6 / 134,7 / 141,5 | 818,4 / 0,0 / 0,0 |

**Com cópias**, C levou menos tempo que B em 24 das 24 comparações pareadas.
Nos oito cenários, a redução das medianas variou de **27,0% a 52,7%** e a economia de espaço
temporário variou de 54,0% a 54,2%. **Sem datas compartilhadas**, B e C seguiram
o mesmo caminho sem índice. Com 500 mil entradas a redução de **92,1%**
de C em relação a A veio da cobertura temporal. O pico de RAM de C ficou
40,9 MB acima do de A nessa amostra.

Cada medição usa um processo novo. O tempo inclui decidir o caminho e criar
o índice quando necessário. Exclui iniciar o processo, preparar e verificar
as entradas e publicar a Gold. O pico de RAM é o máximo residente do processo
inteiro, incluindo as bibliotecas. O espaço temporário soma as páginas lógicas
do SQLite, os arquivos auxiliares ativos do banco e os valores guardados pelo
índice compacto antes do fechamento. Exclui os CSVs e a Silver comuns às três
opções. Essa medida não representa o pico de uso do disco.

Em todas as 99 execuções, a origem e a posição mantidas foram conferidas por
linha. Em amostras independentes, os [testes](../../tests/test_benchmark_gold_dedup.py)
usaram o gravador da Gold para comparar fatos, linhagem, quarentena, contagens
por fonte, relatórios de qualidade e resumos mensais. Em três amostras do BTS
com 1.000 entradas e sobreposições de 0%, 10% e 100%, também conferimos os
totais e as consultas por companhia e rota. Isso motivou o teste de C no
pipeline completo, incluindo os Parquets e as verificações do contrato.

Use o `$batch` definido acima e novas pastas. Cada JSON de cenário inclui as
medições individuais, as medianas e a mediana das diferenças em cada par.

```powershell
uv run --locked python -m scripts.benchmark_gold_combined --batch $batch --rows 10000 100000 --overlap 0 1 10 50 100 --repeat 3 --output data/gold-dedup/combined-2025-01
uv run --locked python -m scripts.benchmark_gold_combined --batch $batch --rows 500000 --overlap 0 --repeat 3 --output data/gold-dedup/combined-2025-500k
```

#### Alternativa 7 · Gold incremental

O [experimento](../../scripts/benchmark_gold_incremental.py) compara duas
formas de gerar os mesmos Parquets mensais a partir de fontes verificadas.
A reconstrução gera todos os meses. A atualização cria uma nova seleção que
referencia as partições anteriores inalteradas e grava apenas os meses cuja
composição mudou. Os 19,21 s da repetição anual medem outro caso, em que a
seleção de arquivos permanece idêntica.

| Cenário | Entradas refeitas (total → incremental) | Total (s) | Incremental (s) | Redução | Novos Parquets (MB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Entrada de dezembro | 7.001.619 → 582.304 | 16,905 | 1,403 | 91,7% | 1.275,56 → 106,66 |
| Fonte tardia de janeiro (amostra) | 13.000 → 2.000 | 0,413 | 0,168 | 59,4% | 2,52 → 0,28 |

**Dezembro.** A base de janeiro a novembro tinha 6.419.315 linhas e levou
15,506 s para ser criada uma vez. A atualização reutilizou as 11 partições.
Os dois métodos usam Arrow para gerar fatos e linhagem quando há uma única
fonte verificada no mês, sem duplicatas internas nem quarentena. Cada fonte
precisa ter linhas aceitas em um único mês, determinado por `FlightDate`.
O script rejeita fontes que abrangem vários meses.

**Fonte tardia.** A amostra inicial contém 1.000 linhas por mês. Dois arquivos
de janeiro compartilham 500 linhas e têm colunas em ordem inversa. O arquivo
de menor SHA-256 chega por último. Reprocessar janeiro com a deduplicação
exata da Gold transferiu a origem mantida das 500 cópias para a nova fonte.
Das 13.000 entradas, 12.500 foram mantidas. A seleção anterior permaneceu
intacta. O mesmo processamento exato se aplica a meses com duplicatas
internas ou quarentena. Os [testes](../../tests/test_benchmark_gold_incremental.py)
cobrem esses casos e alterações indevidas nos arquivos anteriores.

**Limites da medição.** Os tempos são medianas de três pares em ordem
alternada. Incluem a construção das partições e os hashes dos novos Parquets.
Os MB decimais representam arquivos novos, sem contar os reutilizados. A
verificação inicial, a criação da base e a conferência final ficam fora do
cronômetro. A primeira reconstrução foi comparada à Gold de referência em
todas as colunas de fatos, linhagem e quarentena e nas contagens por fonte.
As demais execuções tiveram os mesmos hashes dos Parquets. Conferimos também
os hashes da base antes e depois. A seleção existe em memória e os arquivos
são temporários. A medição não inclui publicar uma Gold de produção, adaptar
as consultas ou consolidar as partições nos três arquivos do contrato atual.

Execute na raiz, com o mesmo `$batch` acima e uma pasta nova. Permanecem
`environment.json`, `december.json` e `late.json`, com tempos e volumes por par.

```powershell
uv run --locked python -m scripts.benchmark_gold_incremental --batch $batch --repeat 3 --sample-rows 1000 --output data/gold-incremental/bts-2025-01
```

### Consultas e cobertura

A auditoria levou 14,07 s. A abertura verificada da sessão analítica levou
1,12 s. A tabela mostra cinco consultas por agrupamento na mesma sessão
Python, na ordem apresentada. O tempo inclui o cálculo dos quantis e a criação
das linhas de resultado. Serialização, rede e chamadas HTTP ficam de fora.

| Agrupamento | Grupos | Mediana | Mínimo–máximo |
| --- | ---: | ---: | ---: |
| Geral | 1 | 5,45 s | 4,53–6,70 s |
| Mês | 12 | 9,38 s | 8,26–10,53 s |
| Companhia | 14 | 11,99 s | 10,85–12,63 s |
| Rota com sentido definido | 6.938 | 12,54 s | 12,35–13,30 s |

Os 365 dias tiveram registros. A auditoria não encontrou IDs de aeroportos
desconhecidos, linhas em quarentena, chaves candidatas repetidas nem cópias
exatas excluídas. Uma conferência independente com DuckDB nos CSVs originais
reproduziu, mês a mês, as contagens de registros, cancelamentos, desvios e os
numeradores e denominadores das duas taxas de atraso.

| Indicador | Eventos | Base | Taxa |
| --- | ---: | ---: | ---: |
| Atraso na partida | 1.499.155 | 6.898.743 | 21,73% |
| Atraso na chegada | 1.534.638 | 6.879.484 | 22,31% |
| Cancelamento | 102.876 | 7.001.619 | 1,47% |
| Desvio | 19.258 | 7.001.619 | 0,28% |

Dos voos cancelados, 4.285 tinham atraso de partida preenchido. Eles entraram
na taxa de cancelamento e ficaram fora das duas taxas de atraso. Em setembro,
um voo sem cancelamento nem desvio estava sem medida de atraso na chegada.
Ele permaneceu no lote e ficou fora do denominador desse indicador.

## Diagnóstico da Silver

A [Silver v7](../../src/aeroflow/validation/silver.py) consumiu **784,81 s**
na rodada integrada, ou **8.921 linhas/s**. Na repetição, verificar os 12 lotes
existentes levou 2,81 s. O custo da primeira carga ficou entre 111,07 e
113,59 µs por linha nos 12 meses. Julho teve a maior duração (70,68 s) e
o maior volume (631.428 linhas), com custo por linha próximo da média (112,09 µs).

Cada arquivo tem dois controles independentes em `duplicates.sqlite3`.
A tabela `seen` recebe o SHA-256 da linha original serializada em JSON
(32 bytes). A tabela `candidate_keys` recebe o hash hexadecimal da chave
normalizada (64 caracteres) quando os seis campos estão disponíveis. Em
2025, todas as linhas eram elegíveis. Foram **14.003.238 tentativas de
inserção** sem repetições. A Silver marca as ocorrências e conserva as linhas.
Uma linha em quarentena também pode ter chave completa.

### O que medimos em julho

O monitor anual encontrou 2.847 das 3.008 amostras de `aeroflow.validation`
nas duas chamadas de inserção. Os 94,65% descrevem a frequência das amostras.
O escalonamento da thread de monitoramento pode favorecer chamadas nativas.

O [diagnóstico isolado](../../scripts/benchmark_silver.py) reconstruiu julho
em duas pastas temporárias. A chamada direta levou **64,32 s** e a execução
com `cProfile` levou 89,09 s. Ambas reproduziram o manifesto de referência
(exceto o horário), incluindo os hashes dos Parquets de aceitos e quarentena.
A execução direta não inclui a orquestração anual. Com o profiler, as chamadas
SQLite de `_build_batch` acumularam 24,90 s, `validate_row` acumulou 30,76 s
e `flush` levou 2,80 s. A instrumentação afeta principalmente as funções
com muitas chamadas internas.

Medimos a preparação novamente sem o profiler. Os cronômetros por linha
excluem a leitura de CSV e Parquet e incluem o custo de consultar o relógio.
As chaves candidatas reconstruídas coincidiram com as publicadas.

| Operação | Mediana de 3 leituras |
| --- | ---: |
| [Validação e normalização](../../src/aeroflow/validation/silver_schema.py) | 10,63 s |
| JSON e hash da linha original | 5,84 s |
| Montagem e hash da chave candidata | 3,54 s |
| Associação de colunas a valores | 3,04 s |

### Custo dos índices

Reutilizamos as mesmas chaves em memória, na ordem do CSV. Cada rodada
alternou a ordem dos quatro cenários. Cada cenário abriu um banco novo com
os mesmos tipos e comandos da Silver e conferiu cada sinal de repetição
ativo. O cronômetro excluiu a preparação, a criação das tabelas e o fechamento.

No SQLite 3.50.4, o esquema criou uma tabela e um índice automático de chave
primária para cada controle. O banco usou páginas de 4.096 bytes e
`cache_size = -2000`. O tamanho lógico abaixo é o número de páginas
multiplicado pelo tamanho de página antes de fechar a conexão.

| Medianas de 4 rodadas | Tempo | Leitura do processo | Escrita do processo | Banco lógico |
| --- | ---: | ---: | ---: | ---: |
| Controle sem inserções | 0,06 s | 0 GB | 0 GB | 0 MB |
| Somente linha exata | 7,34 s | 2,43 GB | 2,43 GB | 54,53 MB |
| Somente chave candidata | 9,18 s | 3,76 GB | 3,14 GB | 99,07 MB |
| Ambos | 18,49 s | 7,80 GB | 6,28 GB | 153,60 MB |

A mediana da diferença entre ambos e o controle foi **18,43 s**.
Com os dois índices, blocos consecutivos de 100.000 linhas levaram 1,82,
2,73, 2,98, 3,15, 3,32 e 3,36 s de mediana. O trecho final de 31.428 linhas
ficou fora dessa comparação. O crescimento do banco e a competição por cache
podem explicar a desaceleração. Os contadores de E/S incluem operações em
cache e não medem diretamente o tráfego físico do SSD. Na reconstrução direta
de julho, o processo leu 8,77 GB e escreveu 6,33 GB. O volume de escrita
próximo ao ensaio dos índices reforça a prioridade de investigar o SQLite.

### Limites do diagnóstico

O perfil registrou 6.314.280 chamadas de `_number` em julho. Os
[experimentos da Silver](#experimentos-da-silver) avaliam as conversões,
os índices, a serialização e o processamento paralelo por arquivo.

Os tempos dos ensaios isolados não devem ser somados nem extrapolados para
o ano. Julho não contém rejeições ou duplicatas. Os [testes](../../tests/test_benchmark_silver.py)
incluem cópias, chaves iguais em registros diferentes, quarentena com e sem
chave, largura inválida e divergência de indicadores. Qualquer otimização
deve preservar essas distinções, os motivos e a posição de cada linha.

Para reproduzir após a [rodada anual](#como-reproduzir-a-rodada), use uma
pasta nova. `profile.json` e `standalone.json` registram as reconstruções.
`preparation.json` e `indexes.json` guardam as rodadas e medianas. As chaves
ficam em memória apenas durante o diagnóstico.

```powershell
$id = "8e1889b42eb9a78bad273d7bb415305e4fe86af4d154fe40203484c402081eb5"
uv run --locked python -m scripts.benchmark_silver --source "data/bts-2025/production-01/bronze/$id.raw" --output data/bts-2025/silver-july-01 --profile --prepare-repeat 3 --repeat 4
uv run --locked python -c "import pstats; pstats.Stats('data/bts-2025/silver-july-01/silver.prof').strip_dirs().sort_stats('cumulative').print_stats(30)"
```

## Experimentos da Silver

O objetivo foi reduzir o tempo de construção por arquivo e avaliar a execução
de meses independentes em paralelo. A [Silver v7](../../src/aeroflow/validation/silver.py)
continua sendo a referência. O código experimental vive em `scripts/`.

### Critérios de equivalência

- Reproduzir os dois indicadores de repetição por linha na ordem do CSV.
  Uma chave candidata incompleta conserva o valor nulo.
- Exigir as seis contagens originais e os mesmos SHA-256 de `silver.parquet`
  e `quarantine.parquet`. Essa comparação inclui ordem, motivos, chaves,
  procedência e grupos de linhas. Usamos o tamanho padrão de 10.000 linhas.
- Usar pastas temporárias independentes e recusar pastas de resultados já
  existentes. Uma falha interrompe o ensaio antes do resumo.
- Separar a medição de índices da reconstrução dos Parquets. Os percentuais
  abaixo comparam medianas dentro do mesmo ensaio.

### Cache e conjuntos em memória

O [ensaio dos índices](../../scripts/benchmark_silver_indexes.py) repetiu
631.428 pares de chaves de julho em quatro rodadas com ordem rotativa.
Cada cenário começou em um processo novo. O tempo inclui ler os 61,88 MB
de chaves temporárias e verificar os indicadores. A preparação das chaves
e a abertura e o fechamento do banco ficam de fora. A alternativa 3 mudou
apenas o cache. A alternativa 5 usou dois conjuntos Python por arquivo.

| Estratégia | Tempo | CPU | Pico RSS | Leitura | Escrita | Temporários do índice |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite padrão | 19,132 s | 18,83 s | 112,93 MB | 7.864 MB | 6.278 MB | 153,57 MB |
| Cache de 32 MiB | 7,858 s | 7,82 s | 151,36 MB | 1.555 MB | 1.617 MB | 152,66 MB |
| Cache de 128 MiB | 3,843 s | 3,83 s | 275,07 MB | 62 MB | 37 MB | 78,60 MB |
| Dois conjuntos | 0,666 s | 0,66 s | 314,99 MB | 62 MB | 0 MB | 0 MB |

O cache de 128 MiB reduziu o tempo em **79,91%**. Os conjuntos reduziram
o tempo em **96,52%** e aumentaram o pico de memória em cerca de 202 MB
frente ao padrão. Os temporários incluem o banco e arquivos auxiliares
antes do fechamento, sem o arquivo comum de chaves. O tamanho observado
depende de quantas páginas já saíram do cache. A E/S é a do processo.

### Conversões, serialização e PyArrow

O [segundo ensaio](../../scripts/benchmark_silver_variants.py) reconstruiu os
Parquets das primeiras 50.000 linhas de julho em três rodadas, alternando
a posição dos cenários. A amostra foi regravada como CSV com referência
própria. Os tempos incluem iniciar e encerrar o processo. Todos os modos
usam o mesmo gravador experimental e blocos de 10.000 registros.

| Modo | Mudança | Tempo | CPU | Pico RSS |
| --- | --- | ---: | ---: | ---: |
| `default` | SQLite padrão | 4,440 s | 3,62 s | 220,68 MB |
| `cache128` | Cache de 128 MiB | 3,707 s | 2,84 s | 227,44 MB |
| `sets` | Dois conjuntos | 3,222 s | 2,39 s | 226,26 MB |
| `numeric` | Conjuntos e conversões otimizadas | 2,640 s | 1,80 s | 222,50 MB |
| `encoder` | Conjuntos e codificador JSON reutilizado | 3,099 s | 2,28 s | 226,65 MB |
| `arrow` | Conversões com horários vetorizados e conjuntos | 2,637 s | 1,81 s | 225,40 MB |
| `fast` | Conjuntos, conversões escalares e codificador | 2,533 s | 1,70 s | 222,88 MB |
| `vector` | Conjuntos, conversões com Arrow e codificador | 2,554 s | 1,73 s | 225,23 MB |

As [variantes de transformação](../../scripts/silver_variants.py) isolam
três decisões.

- **6 · Conversões.** Tratar os formatos comuns de hora, atraso e indicador,
  com caches de até 4.096 valores para horários e atrasos. Encaminhar casos
  fora desse caminho ao validador v7. A mediana caiu 18,05% frente a `sets`.
- **7 · JSON.** Reutilizar o codificador da linha e da chave candidata com
  as mesmas opções. A redução isolada foi de 3,80% frente a `sets`.
- **8 · PyArrow.** Converter as quatro colunas de horários em minutos por
  bloco. Incluímos construir os vetores e recuperar os valores em Python.
  O restante da validação continua por linha. A diferença de 0,82% entre
  `vector` e `fast` é pequena diante da variação das três rodadas.

A combinação escalar `fast` reduziu a mediana em **42,95%** frente a
`default`. Selecionamos essa combinação para o teste mensal pela simplicidade
e pelo resultado próximo ao da versão vetorizada.

### Paralelismo por mês

A alternativa 9 processou julho e fevereiro completos, os meses de maior e
menor volume de 2025. Cada cenário leu as mesmas **1.136.312 linhas** em
uma rodada. Um processo executou ambos os arquivos em sequência. Dois
processos receberam um arquivo cada. Cada arquivo teve uma raiz exclusiva.

| Implementação | Processos | Tempo | CPU somada | Soma dos picos RSS | Leituras | Escritas |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Silver v7 | 1 | 124,65 s | 112,69 s | 154,70 MB | 15,461 GB | 11,246 GB |
| Silver v7 | 2 | 65,96 s | 113,83 s | 302,85 MB | 15,461 GB | 11,246 GB |
| Protótipo `fast` | 1 | 39,35 s | 38,41 s | 420,81 MB | 1,643 GB | 0,100 GB |
| Protótipo `fast` | 2 | 22,60 s | 39,12 s | 761,31 MB | 1,643 GB | 0,100 GB |

O paralelismo reduziu o tempo da Silver v7 em **47,08%** e o do protótipo em
**42,55%**. O tempo inclui a criação e o encerramento dos processos. CPU e E/S
são somadas dentro das tarefas. A soma dos picos de memória dos processos
exclui o coordenador e pode superar o pico simultâneo.

As contagens e os hashes dos dois Parquets de cada mês coincidiram em todos
os cenários. A referência chama `build_silver`, publica em uma pasta isolada e
verifica o lote. O protótipo escreve Parquets temporários e confere contagens
e hashes, sem o diário de execuções, o manifesto ou a publicação atômica.
A comparação entre os gravadores é indicativa. Nenhum cenário exercitou
concorrência no catálogo compartilhado, Bronze ou Gold.

### Decisão e limites

Selecionamos `fast` para o [ensaio integrado](#ensaio-integrado-da-silver)
com **um processo**, para medir o efeito das transformações isoladamente.
Os conjuntos crescem com as chaves distintas. Para entradas maiores ou RAM
limitada, manter o cache SQLite de 128 MiB como opção de comparação. O
paralelismo merece uma avaliação separada com um limite de memória e testes
de falhas, recuperação, publicação e reuso no catálogo compartilhado.

Os meses reais não contêm cópias ou rejeições. Os
[testes](../../tests/test_benchmark_silver.py) cobrem esses casos, inclusive
na fronteira entre blocos, e comparam as conversões de horário para todos
os textos de quatro dígitos. A amostra e os dois meses não estimam o ganho
do pipeline anual. A implementação de produção permanece igual.

### Reprodução dos experimentos da Silver

Após a [rodada anual](#como-reproduzir-a-rodada), use uma pasta nova por
comando. O primeiro grava `indexes.json`. Os demais gravam `round-N.json` e
`summary.json`. Os arquivos de dados e os resultados detalhados ficam locais.

```powershell
$bronze = "data/bts-2025/production-01/bronze"
$july = "$bronze/8e1889b42eb9a78bad273d7bb415305e4fe86af4d154fe40203484c402081eb5.raw"
$feb = "$bronze/fd6b7aa423cfe89be9d8dfa9374ffe23e6d42ea306b710b58313dba0ca0cfa0e.raw"
uv run --locked python -m scripts.benchmark_silver_indexes --source $july --output data/bts-2025/silver-711-indexes --repeat 4
uv run --locked python -m scripts.benchmark_silver_variants --sources $july --rows 50000 --modes default cache128 sets numeric encoder arrow fast vector --repeat 3 --output data/bts-2025/silver-711-prefix
uv run --locked python -m scripts.benchmark_silver_variants --sources $july $feb --modes production fast --workers 1 2 --repeat 1 --output data/bts-2025/silver-711-full
```

## Ensaio integrado da Silver

A rodada de 2025 avalia as alternativas 5, 6 e 7 em sequência, com o mesmo
pipeline e os mesmos 12 CSVs da referência `production-01`. A Gold usa a
configuração C nas duas rodadas. O tempo inclui o catálogo, a verificação
de integridade e a publicação local. A auditoria e as consultas são medidas
separadamente.

### Escopo e memória

O [executor experimental](../../scripts/benchmark_silver_year.py) substitui
`_build_batch` temporariamente no processo do benchmark, apenas para o
diretório Silver da rodada. Ele restaura a função ao sair, inclusive em caso
de erro. O pipeline conserva os bloqueios, o diário de execuções, os eventos,
o catálogo e o reuso. O gravador experimental chama os mesmos mecanismos de
progresso, verificação de manifesto e publicação por renomeação atômica.

Cada fonte começa com dois conjuntos vazios. As conversões otimizadas
encaminham casos não reconhecidos ao validador v7. O gravador reutiliza o
codificador JSON. Antes de cada bloco de 10.000 linhas, ele verifica se
o próximo bloco ultrapassaria **700.000 linhas** na fonte ou se a memória
residente do processo já atingiu **512 MiB**. Escolhemos limites acima das
631.428 linhas do maior mês e dos 420,81 MB observados no ensaio anterior.

Se uma condição for atendida, o gravador transfere os dois conjuntos para
o SQLite temporário com a configuração padrão. O restante da fonte usa o
mesmo banco. Isso preserva a detecção de repetições anteriores à transferência.
O limite de RAM é um gatilho entre blocos. A memória pode ultrapassá-lo
durante um bloco ou durante a transferência.

### Resultado anual com a Gold C

| Medida | Silver v7 atual | Experimento 5 + 6 + 7 |
| --- | ---: | ---: |
| Bronze | 6,57 s | 6,22 s |
| Silver | 784,81 s | 260,96 s |
| Gold | 137,50 s | 134,88 s |
| **Pipeline completo** | **929,81 s** | **402,97 s** |
| Linhas por segundo no pipeline | 7.530 | 17.375 |
| CPU do processo | 919,11 s | 400,81 s |
| Pico RSS amostrado no pipeline | 407,36 MB | 552,46 MB |
| Leituras do processo | 118,78 GB | 34,26 GB |
| Escritas do processo | 74,05 GB | 5,11 GB |
| Repetição com 25 etapas reutilizadas | 15,61 s | 15,44 s |

O tempo da Silver caiu **66,75%**, com redução em todos os meses, de
65,52% em julho a 67,86% em março. A vazão dessa camada passou de 8.921
para 26.830 linhas/s. O pipeline economizou **8 min 47 s** (56,66%) na
primeira carga. A Silver ainda representa 64,76% do tempo total. A redução
de 93,10% nas escritas se refere aos contadores do processo, que incluem
operações em cache.

**Memória.** O pico amostrado aumentou 145,10 MB e chegou a **526,87 MiB**.
Nenhum dos 12 arquivos acionou a transferência para SQLite. O maior valor registrado pela
Silver nas verificações entre blocos e ao encerrar a escrita foi **367,85 MiB**
em julho.
O monitor amostra o processo inteiro a cada 250 ms e guarda o máximo sem
o instante ou a etapa correspondente. Não é possível atribuir esse pico
a uma camada específica. Estes resultados não garantem uma execução dentro
de 512 MiB.

### Equivalência e recuperação

A [comparação independente](../../scripts/compare_silver_years.py) verificou
as 12 fontes Bronze, os manifestos Silver (exceto a data de criação),
os hashes dos 24 Parquets Silver e os três Parquets Gold. O lote Gold v2,
a auditoria, o resumo geral e os resultados de 12 meses, 14 companhias e
6.938 rotas coincidiram. As duas rodadas retiveram 7.001.619 linhas.
Conferimos as etapas persistidas no catálogo e os registros de execução
da Silver na primeira carga e na repetição.

Os [testes de falha](../../tests/test_benchmark_silver.py) forçam a migração
por volume e por RSS, inclusive com duplicatas e quarentena. Cobrem alteração
de Bronze, falha na escrita após a migração e encerramento do processo antes
e depois da publicação. Os [testes anuais](../../tests/test_benchmark_year.py)
incluem ano bissexto e adulterações do manifesto, do diário e do catálogo.

### Decisão de adoção

Essa rodada qualificou as alternativas 5, 6 e 7 para os próximos testes.
Cada versão rodou uma vez no mesmo ambiente, em horários diferentes.
Nenhuma fonte mensal acionou a migração. Os [ensaios de escala](#memória-escala-e-paralelismo)
medem esse custo separadamente e avaliam a execução paralela.

Para reproduzir, mantenha a [referência anual](#como-reproduzir-a-rodada)
em `production-01` e use uma pasta nova para o experimento. O arquivo
`silver-experiment.json` registra limites, contagens e decisões por fonte.
O comparador grava `comparison.json` após conferir a equivalência.

```powershell
uv run --locked python -m scripts.benchmark_silver_year --inputs data/bts-2025 --output data/bts-2025/silver-712-01 --year 2025 --repeat 5
uv run --locked python -m scripts.compare_silver_years --reference data/bts-2025/production-01 --candidate data/bts-2025/silver-712-01 --output data/bts-2025/silver-712-01/comparison.json
```

## Memória, escala e paralelismo

### O que acontece acima de 700 mil linhas

O [ensaio de escala](../../scripts/benchmark_silver_scale.py) concatenou
registros reais de 2025 em ordem mensal, com um cabeçalho e três controles
no fim de cada arquivo. Cada tamanho rodou uma vez em processo novo. Os
tempos da Silver excluem a montagem do CSV, a Bronze e a conferência externa.

| Linhas, incluindo controles | Silver | Pico RSS da Silver | Cópia dos índices | SQLite temporário |
| ---: | ---: | ---: | ---: | ---: |
| 1.000.000 | 65,37 s | 400,03 MiB | 15,96 s | 243,25 MB |
| 2.000.000 | 159,70 s | 403,07 MiB | 16,66 s | 486,33 MB |
| 5.000.000 | 427,79 s | 401,18 MiB | 16,39 s | 1.223,18 MB |

Os dois conjuntos migraram após 700.000 linhas nos três casos, antes de
atingir 512 MiB. A cópia já está incluída no tempo da Silver. O tamanho do
SQLite corresponde ao arquivo principal antes do fechamento. O pico de
RAM da construção variou pouco, mas a vazão caiu de 15,3 mil para 11,7 mil
linhas/s. Para arquivos grandes, reserve espaço também para CSV, Bronze,
Parquets, diários e escritas simultâneas.

Conferimos os campos dos Parquets mensais em blocos, o novo identificador da
fonte e a numeração das linhas. Após a migração, a cópia da primeira linha
recebeu as duas flags, a alteração de `Tail_Number` repetiu apenas a chave e
a linha com duas colunas foi para quarentena. A repetição reutilizou a saída.
A conferência externa antecede essa repetição no mesmo processo. Com 5 milhões,
o RSS chegou a 836,11 MiB durante o reuso, incluindo memória retida da
conferência. O pico de 401,18 MiB descreve apenas a construção da Silver.

Repetimos o arquivo de 1 milhão com gatilho de **320 MiB**. A memória
acionou a migração após 460.000 linhas. A cópia levou 9,52 s, o pico foi
de 325,72 MiB e a Silver levou 78,09 s. O hash da fonte e os dois hashes
de saída coincidiram com o primeiro ensaio. Antecipar a migração poupou
74,31 MiB no pico e custou 12,72 s nesta comparação. A verificação entre
blocos permite ultrapassar o gatilho.

### Escolha do número de processos

O [executor experimental](../../scripts/benchmark_parallel_silver.py)
leu as primeiras 50.000 linhas de cada mês. A referência foi construída
com a Silver v7. Cada configuração processou as mesmas 600.000 linhas
quatro vezes em diretórios novos. A ordem girou uma posição a cada
rodada. O tempo inclui criação dos processos, verificação pelo coordenador,
publicação em ordem e encerramento. Fora do cronômetro, comparamos contagens
e hashes dos dois Parquets de cada fonte com a referência.

O orçamento de **2 GiB** é uma hipótese de planejamento para a Silver.
Reservamos 256 MiB para o coordenador e 512 MiB por processo de trabalho,
com gatilho de 448 MiB e margem nominal de 64 MiB por processo. A seleção
exige que tanto a reserva quanto o maior pico observado caibam no orçamento.
Entre as configurações elegíveis, escolhemos a menor que ficou até 5% da
melhor mediana. O sistema operacional não impôs esses limites.

| Processos de trabalho | Mediana | Maior pico conjunto | Reserva com coordenador |
| ---: | ---: | ---: | ---: |
| 1 | 24,25 s | 357,08 MiB | 768 MiB |
| 2 | 18,81 s | 567,87 MiB | 1.280 MiB |
| **3** | **12,16 s** | **781,32 MiB** | **1.792 MiB** |
| 4 | 10,15 s | 979,59 MiB | 2.304 MiB |

Quatro processos foram mais rápidos na amostra. A reserva para meses
completos excedeu o orçamento. Selecionamos **três** para a rodada anual.
As 16 medições mantiveram os resultados da Silver v7. A primeira linha
inclui um processo de trabalho separado do coordenador.

### Concorrência e recuperação

O coordenador conclui a Bronze, distribui uma tarefa por fonte distinta
e publica a Silver na ordem de entrada. Cada processo escreve em uma pasta
privada por hash, com diário e bloqueio próprios. O coordenador confere
Bronze, manifesto e contagens, renomeia a pasta pronta e registra a publicação
no diário compartilhado. A Gold começa após o encerramento dos processos.
Somente o coordenador escreve no catálogo. Uma repetição completa dispensa
a criação de processos.

Os [testes de recuperação](../../tests/test_benchmark_year.py) cobrem
contenção pelo mesmo bloqueio do coordenador, falha antes da segunda
publicação Silver e encerramento abrupto após a Gold, antes da transação
do catálogo. O primeiro caso de falha reaproveita a primeira Silver publicada
e a segunda saída privada verificada. No segundo, a próxima execução marca a
anterior como interrompida e reutiliza as cinco etapas das duas fontes.
Cada cenário termina com um único lote registrado.

O bloqueio é exclusivo deste executor. A pasta da rodada deve ser privada.
Uma interrupção pode deixar resultados privados até a retomada. O catálogo
mostra o avanço da publicação em ordem. O trabalho dos demais processos
ainda não aparece em tempo real por bloco.

O [monitor](../../scripts/benchmark_memory.py) mede a memória residente
nas extremidades de cada fase e aproximadamente a cada 100 ms. Na Silver,
soma o coordenador e seus descendentes ativos em cada amostra. Páginas
compartilhadas podem ser contadas mais de uma vez e picos curtos podem
escapar. Bronze e Gold rodam no coordenador. Os picos incluem memória já
residente no início da fase. O pico sequencial anterior de 526,87 MiB
abrange o pipeline inteiro em um processo amostrado a cada 250 ms.

### Doze meses com três processos de trabalho

| Fase | Primeira carga | Pico RSS | Repetição | Pico RSS na repetição |
| --- | ---: | ---: | ---: | ---: |
| Bronze | 9,20 s | 110,12 MiB | 9,61 s | 237,94 MiB |
| Silver | 128,06 s | 1.186,84 MiB | 3,35 s | 237,07 MiB |
| Gold | 143,30 s | 387,63 MiB | 3,45 s | 293,00 MiB |
| Pipeline com registro no catálogo | **280,71 s** | **1.186,84 MiB** | **16,45 s** | **293,00 MiB** |

A primeira carga economizou **122,26 s (30,34%)** em relação aos 402,97 s
do experimento sequencial com as alternativas 5, 6 e 7. A redução foi de
**69,81%** sobre os 929,81 s da referência de produção com Gold C.
A Gold passou a responder por **51,05%** da duração. A repetição reutilizou
as 25 etapas e levou cerca de um segundo a mais que os 15,44 s anteriores.
Auditoria e consultas ficam fora desses tempos.

O pico do pipeline na tabela é a maior amostra entre as três fases.
Em `memory-fresh.json` e `memory-replay.json`, a duração da Silver inclui
todo o ciclo dos processos. Os 260,96 s anteriores somavam as etapas
sequenciais. Agora o catálogo mede espera, verificação e publicação pelo
coordenador. Os contadores de CPU e E/S de `fresh.json` também se limitam ao
coordenador. O arquivo `silver-experiment.json` registra o trabalho por fonte.
Um mesmo processo atende vários meses e seu pico histórico é cumulativo.

Cada processo construiu quatro meses, sem migrar para SQLite. O maior
pico individual foi de 404,40 MiB. A validação conferiu as 12 fontes, os
12 manifestos Silver (exceto a data de criação), os hashes dos 24 Parquets
Silver e dos três Parquets Gold, o identificador do lote, os diários Silver
e a integridade do catálogo. A auditoria cobriu os 365 dias e os 7.001.619
registros foram mantidos. O resumo geral, os 12 meses, as 14 companhias e
as 6.938 rotas coincidiram com a rodada sequencial em todos os campos.

### Memória das consultas após a carga

O [ensaio de consultas](../../scripts/benchmark_memory.py) abriu o lote Gold
em um processo novo e executou cinco consultas por agrupamento na mesma
sessão. Medimos essa fase novamente porque os testes automatizados rodaram
durante parte das consultas da rodada anual. A carga, a repetição e a
auditoria já haviam terminado. Usamos `memory-queries.json` para os tempos.

A sessão levou **144,24 s** com pico de **4.118,41 MiB (4,02 GiB)**.
As medianas foram 3,83 s para o resumo geral, 6,24 s por mês, 8,15 s por
companhia e 10,79 s por rota. Cada consulta devolve todos os grupos da
dimensão. A ordem foi fixa e o pico cobre a sessão inteira. Uma medição
isolada por dimensão seria necessária para atribuir o consumo. O orçamento
de 2 GiB cobre somente a Silver. Para dimensionar a aplicação completa,
investigar também o uso de memória durante sessões longas de análise.

### Decisão para implementação futura

Manter **5, 6 e 7** como candidatas em conjunto, com migração automática
para SQLite. Priorizar a integração sequencial para preservar um único
fluxo de publicação. Tratar o paralelismo como opção separada. Três processos
foram uma boa escolha nesta máquina para vários arquivos independentes.
Um único CSV grande continua usando um processo de trabalho.

O resultado anual vem de uma execução por configuração em horários distintos.
Não medimos vários arquivos de 5 milhões em paralelo nem impusemos um limite
físico de memória. Antes de ativar a concorrência fora do ensaio, dimensionar
a reserva conforme a RAM e o disco disponíveis, definir recuperação de pastas
órfãs e integrar o progresso dos processos à observabilidade. O paralelismo
continua experimental.

### Reprodução dos ensaios de escala

Use as duas referências anteriores e diretórios novos de saída.
O comando anual abaixo reproduz a escolha desta máquina. Consulte
`sweep-713-01/summary.json` para escolher a quantidade de processos em
outro ambiente. Os arquivos temporários dos ensaios de escala e das amostras
são removidos ao final. As medições e a rodada anual ficam em `data/bts-2025/`.

```powershell
uv run --locked python -m scripts.benchmark_silver_scale --reference data/bts-2025/production-01 --output data/bts-2025/scale-713-01
uv run --locked python -m scripts.benchmark_silver_scale --reference data/bts-2025/production-01 --output data/bts-2025/scale-713-rss-01 --rows 1000000 --rss-mib 320
uv run --locked python -m scripts.benchmark_parallel_silver sweep --reference data/bts-2025/production-01 --rows 50000 --repeat 4 --output data/bts-2025/sweep-713-01
uv run --locked python -m scripts.benchmark_parallel_silver annual --inputs data/bts-2025 --year 2025 --repeat 5 --workers 3 --output data/bts-2025/parallel-713-01
uv run --locked python -m scripts.compare_silver_years --reference data/bts-2025/silver-712-01 --candidate data/bts-2025/parallel-713-01 --output data/bts-2025/parallel-713-01/comparison.json
$batch = (Get-Content data/bts-2025/parallel-713-01/comparison.json -Raw | ConvertFrom-Json).batch_id
uv run --locked python -m scripts.benchmark_memory --batch "data/bts-2025/parallel-713-01/gold/${batch}-v2" --repeat 5 --output data/bts-2025/parallel-713-01/memory-queries.json
```

## Diagnóstico final das consultas

### Uma rodada, três alternativas

O [ensaio isolado](../../scripts/benchmark_query_options.py) executou uma
consulta por combinação de dimensão e configuração, em 16 processos novos
e sequenciais. A ordem das configurações girou a cada dimensão. O lote
`parallel-713-01` tem os mesmos Parquets Gold da referência original.
Comparamos o hash da serialização de todas as linhas e campos ordenados
por nome. Os resultados coincidiram nas quatro dimensões.

| Agrupamento | Consulta atual | Pico da sessão atual | Consulta com chaves únicas | Pico da sessão com chaves únicas |
| --- | ---: | ---: | ---: | ---: |
| Geral | 3,09 s | 2.957 MiB | 1,02 s | 1.527 MiB |
| Mês | 3,44 s | 3.138 MiB | 0,88 s | 1.473 MiB |
| Companhia | 3,42 s | 3.236 MiB | 0,82 s | 1.432 MiB |
| Rota | 3,75 s | 3.359 MiB | 0,95 s | 1.670 MiB |

A tabela acima cronometra a consulta após abrir a sessão. Abaixo, o tempo
soma as quatro sessões, incluindo a verificação dos arquivos, a preparação
da conexão, a consulta com perfil do DuckDB e o fechamento. O pico é o maior
RSS amostrado entre elas. A coluna temporária usa o perfil do DuckDB.

| Configuração | Quatro sessões | Pico RSS | Pico temporário |
| --- | ---: | ---: | ---: |
| Atual | 17,89 s | 3.359 MiB | 0 MiB |
| Duas threads | 23,06 s | 3.627 MiB | 0 MiB |
| Limite de 1 GB no DuckDB | 27,38 s | 2.343 MiB | 3.279 MiB |
| **Verificação de unicidade** | **10,12 s** | **1.670 MiB** | **0 MiB** |

### Por que a verificação funcionou

A [visão de linhagem](../../src/aeroflow/gold/lineage.py) calcula
`row_number()` por chave candidata, ordenando por retenção, origem e linha.
O operador `WINDOW` teve o maior tempo acumulado nos quatro perfis atuais.
A soma por operador inclui trabalho simultâneo de várias threads. Os perfis
não permitem atribuir todo o RSS a um operador ou concluir que há vazamento.

A candidata verifica a existência de grupos com mais de uma linha na
linhagem completa antes de aplicar filtros. A verificação levou de 0,59 a
0,71 s por conexão. Com no máximo uma linha por grupo, a posição é sempre 1.
Nesse caso, a conexão usa uma visão com essa constante e o plano dispensa
`WINDOW`. Qualquer repetição, inclusive duas chaves nulas, mantém o cálculo
original para o lote inteiro. Nenhuma linha é removida pela verificação.
A decisão vale apenas para a conexão e pressupõe o lote imutável durante a
sessão. Lotes com repetições pagam a verificação adicional.

Escolhemos a verificação de unicidade para a candidata. O limite de memória
do DuckDB gerou escrita temporária e o processo ainda ultrapassou 1 GB.
Duas threads pioraram o tempo e o maior pico. Encerramos a investigação
com essas três alternativas.

## Homologação da candidata sequencial

O [executor isolado](../../scripts/benchmark_candidate.py) usa a Gold C e
reaproveita o [gravador experimental](../../scripts/benchmark_silver_year.py)
da Silver. As alternativas 5, 6 e 7 combinam conjuntos em memória, conversões
com retorno às regras v7 e reutilização do codificador JSON. Antes de cada
bloco, o gravador migra para SQLite se o próximo bloco ultrapassar 700.000
linhas ou se o processo atingir 512 MiB. Os ensaios de escala acima exercitam
os dois gatilhos. O paralelismo entre arquivos ficou fora da candidata.

A configuração analítica é temporária e restrita à Gold da rodada.
O ensaio precedeu a integração em produção. O benchmark, o perfil e o
comparador compartilham a mesma lista de agrupamentos. A referência original
usa o cálculo analítico sem o atalho.

### Resultado anual de 2025

| Medida | Original A | Produção com Gold C | Candidata sequencial |
| --- | ---: | ---: | ---: |
| Primeira carga | 9.136,09 s | 929,81 s | **421,30 s** |
| Bronze | 5,98 s | 6,57 s | 6,06 s |
| Silver | 752,08 s | 784,81 s | 271,70 s |
| Gold | 8.377,06 s | 137,50 s | 142,68 s |
| CPU do processo | 1.653,56 s | 919,11 s | 419,56 s |
| Pico RSS da carga | 325,76 MiB | 388,48 MiB | 523,31 MiB |
| Leitura do processo | 328,22 GB | 118,78 GB | 34,26 GB |
| Escrita do processo | 172,59 GB | 74,05 GB | 5,11 GB |
| Repetição | 19,21 s | 15,61 s | 15,94 s |
| Auditoria posterior | 14,07 s | 13,51 s | 4,83 s |

A carga processou **16.619 linhas/s**. Cumpriu as metas de até 600 s
e redução superior a 90% sobre A. O tempo caiu **95,39%** sobre A e
**54,69%** sobre a produção com Gold C. O pico RSS da carga aumentou.
A execução levou 4,55% a mais que o ensaio sequencial anterior de
402,97 s. Cada configuração foi medida uma vez, em horários diferentes.
O atalho analítico entra em ação após a carga.

A carga inclui registro e publicação. Repetição, auditoria e consultas
têm cronômetros separados. O RSS da carga é amostrado a cada 250 ms.
Os contadores de E/S medem bytes do processo e podem incluir cache.
A pasta da candidata ocupou cerca de 5,10 GB, sem contar os CSVs externos.
Nenhum mês acionou a migração para SQLite.

### Sessão analítica

Cinco consultas por agrupamento, em uma única sessão, levaram **21,01 s**.
As medianas foram 1,05 s no geral, 0,90 s por mês, 0,87 s por companhia
e 1,01 s por rota. O pico RSS amostrado a cada 100 ms foi de **1.799,95 MiB**.
Em relação à sessão anterior de 144,24 s e 4.118,41 MiB, as reduções
observadas foram 85,44% em tempo e 56,30% no pico. A sessão anterior
usou processo novo. A atual reutilizou o processo após a auditoria.
A comparação isolada acima controla melhor essa diferença.

### Integridade e interfaces

O comparador verificou as 12 fontes Bronze, os 12 manifestos Silver
(exceto a criação), os hashes de 24 Parquets Silver e três Gold, o lote,
a auditoria dos 365 dias, o catálogo e os diários Silver. Os 7.001.619
registros foram mantidos. A repetição reutilizou 25 de 25 etapas.
A comparação em Python conferiu os 6.965 resultados, campo por campo,
incluindo 12 meses, 14 companhias, 6.938 rotas e o resumo geral.

A CLI executou `report --group-by month` pelo ponto de entrada Python.
O cliente de teste do FastAPI consultou `GET /api/v1/delays?group_by=month`
no lote pronto. As duas respostas coincidiram com os 12 resultados mensais
da auditoria. A carga anual ocorreu em Python, uma única vez. Os testes
de interfaces não medem latência de rede.

A candidata atingiu os critérios de desempenho e equivalência neste ambiente.
Adotamos a implementação sequencial. Após a integração, reprocessamos o
maior mês (631.428 linhas) com o gravador de produção. O manifesto Silver,
exceto a data de criação, e os hashes dos dois Parquets coincidiram com a
homologação. Conferimos o lote anual existente pelo Python, pela CLI e pelo
cliente de teste da API. Os tempos acima são da homologação. O paralelismo
continua experimental.

### Reprodução da homologação

Usamos `annual-01` como referência histórica e o lote de `parallel-713-01`
para os perfis. É possível usar uma referência local completa com os mesmos
dados e ambiente. Nesse caso, interprete os ganhos em relação à versão
que gerou essa referência. Escolha novas pastas de saída.

```powershell
$root = "data/bts-2025"
$batch = (Get-Content "$root/parallel-713-01/comparison.json" -Raw | ConvertFrom-Json).batch_id
uv run --locked python -m scripts.benchmark_query_options --batch "$root/parallel-713-01/gold/${batch}-v2" --output "$root/options-714-02"
uv run --locked python -m scripts.benchmark_candidate --inputs "$root" --reference "$root/annual-01" --output "$root/candidate-716-01" --year 2025 --repeat 5
```

Os arquivos `fresh.json`, `replay.json`, `audit.json`, `queries.json` e
`query-memory.json` registram as medições locais. `candidate.json` e
`comparison.json` registram as decisões por conexão e a equivalência.
Os booleanos de `interfaces` indicam o uso do atalho. Se houver divergência,
o executor interrompe a comparação antes de salvar o relatório.

## Como reproduzir a rodada

1. Use o [conjunto Reporting Carrier do BTS](https://transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ).
   Salve a [tabela de aeroportos](https://www.transtats.bts.gov/Download_Lookup.asp?Y11x72=Y_NVecbeg_VQ)
   em `data/bts-2025/airport-lookup`. A referência e os arquivos de origem podem mudar.
2. Baixe os 12 ZIPs da tabela abaixo. Extraia o CSV de cada ZIP para
   `data/bts-2025/`. Mantenha os nomes originais, incluindo os parênteses em
   `On_Time_Reporting_Carrier_On_Time_Performance_(1987_present)_2025_1.csv`.
3. Execute os comandos na raiz do projeto. Escolha um novo diretório de saída
   para cada experimento. O script recusa uma pasta existente para evitar a
   reutilização acidental de resultados.

```powershell
uv sync --locked
uv run --locked python scripts/benchmark_year.py --year 2025 --inputs data/bts-2025 --output data/bts-2025/production-01 --repeat 5
```

| Mês (ZIP) | Registros | SHA-256 do CSV |
| --- | ---: | --- |
| [2025-01](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_1.zip) | 539.747 | `d7c7d59452cad1215d9605e8ff350a4bad7282750765084fe57928a5ad275453` |
| [2025-02](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_2.zip) | 504.884 | `fd6b7aa423cfe89be9d8dfa9374ffe23e6d42ea306b710b58313dba0ca0cfa0e` |
| [2025-03](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_3.zip) | 600.872 | `ba031a484a67f743869bc1284a09fa1de61cf35a6da010e87674a3dc128590d0` |
| [2025-04](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_4.zip) | 583.950 | `1124d8e68633acc2aeff5e1f1994a6bdc90af18370aa0440ad8bcbd2928f3307` |
| [2025-05](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_5.zip) | 605.648 | `644c6d36949a7d563b7dc44a3f5fe4091edfcf12384b7b1cd89324536e57f5f8` |
| [2025-06](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_6.zip) | 611.575 | `a5b0b743e01ea5c06fe721f4435923cab6ffc400b714823b614e187a2bea833e` |
| [2025-07](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_7.zip) | 631.428 | `8e1889b42eb9a78bad273d7bb415305e4fe86af4d154fe40203484c402081eb5` |
| [2025-08](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_8.zip) | 602.378 | `8300437f9b545871a3914fe33e4855fa15e3237c6aa3f6996d7e3f34abe6167f` |
| [2025-09](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_9.zip) | 562.439 | `6b189acc187fcb51deb4821f12b87ab68b43a1ea2a34e3bb073a8fd807b1120b` |
| [2025-10](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_10.zip) | 605.844 | `1162446fa628fd43729e28f5741bd1ad5b2a8012deace8efff6595c69f1b3070` |
| [2025-11](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_11.zip) | 570.550 | `6d6d63f3bb312a6695d4a8b17958bc47e4e71fdf7396ec882c9c9a61faa6efc2` |
| [2025-12](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2025_12.zip) | 582.304 | `ed0a645562652fe2d816fbcb13ba46df6e3306344d9c4728c7ce5fe57bbd0db5` |

- Lote Gold v2 · `aa59b240dd85dd87f5e4fa33be742d5d8279f1a76195de083c48beff53364f0d`
- Tabela de aeroportos (SHA-256) · `f92b5c2b90620432e020ee8a700c825acdf6ee8d306a8e815e79b13a80664ab7`

## Como ler os resultados locais

| Arquivo | Conteúdo |
| --- | --- |
| `environment.json` | Início em UTC, ano, plataforma, Python, pacotes, núcleos e memória RAM |
| `fresh.json`, `replay.json` | Tempo decorrido, tempo de CPU, E/S do processo, memória e arquivos SQLite temporários por amostragem, pontos de execução, histórico e etapas do catálogo |
| `strategy.json` | Decisão da Gold, cobertura, comparações, bytes do arquivo auxiliar e contagens do lote |
| `comparison.json` | Verificação opcional de equivalência e medições das duas execuções |
| `audit.json` | Tempo de auditoria, ID do lote, cobertura mensal, verificações de aeroportos, qualidade e populações de atraso |
| `queries.json` | Tempo de abertura da sessão verificada, quantidade de grupos, tempos individuais e medianas |

No caminho direto, a Gold não abre o SQLite. Nesse caso, o amostrador omite
`gold_peak_temp_db_bytes` e a comparação mostra `null`. A decisão em
`strategy.json` e o [teste do diretório temporário](../../tests/test_gold_dedup.py)
explicam os 0 bytes da versão integrada. Uma amostra ausente, por si só, não
comprova que um arquivo nunca existiu.

A cada amostra, o monitor registra o ponto mais interno do código do AeroFlow na
pilha de chamadas da thread do pipeline e espera 250 ms. As contagens ajudam a
localizar trechos custosos. O escalonamento e as chamadas nativas podem enviesar
a amostra. Meça as operações individualmente antes de atribuir uma duração a
uma função específica. Os picos de memória residente (RSS) e de tamanho dos
bancos temporários são máximos observados. No Windows, os contadores de E/S do
processo podem incluir operações em cache. O espaço em disco também precisa
acomodar CSVs originais, camadas persistentes, diários e arquivos intermediários.

Uma rodada em uma máquina serve como referência. A comparação entre a primeira
execução e a repetição mede o reaproveitamento. Para comprovar uma otimização,
repita os processamentos iniciais com as mesmas entradas e o mesmo hardware,
alterando uma variável por vez. Antes de aceitar a mudança, compare registros
retidos, linhagem, motivos de exclusão, contagens e indicadores.

[Decisões de arquitetura](architecture-decisions.md) · [Pipeline](pipeline.md) · [Observabilidade](observability.md) · [Contrato de Gold](gold-contract.md)
