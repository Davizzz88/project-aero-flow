<p align="center"><a href="../../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="../en/pipeline.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Pipeline e contratos de dados

A [CLI](cli.md) e a [API](api.md) compartilham o
[pipeline em Python](../../src/aeroflow/pipeline.py). A CLI processa arquivos locais
de forma síncrona. O envio por HTTP publica Bronze primeiro. Uma tarefa na fila
usa esses objetos para executar Silver e Gold. Os dois caminhos registram os
resultados no mesmo catálogo quando usam a mesma raiz.

## Armazenamento e identificadores

Os caminhos abaixo são relativos à raiz dos dados. A CLI usa `data/` por padrão
e aceita `--data-root`. Para usar a API com escrita, defina `AEROFLOW_DATA_ROOT`
com o mesmo diretório. Em Python, passe `data_root` explicitamente.

| Local | Conteúdo | Duração |
| --- | --- | --- |
| `bronze/<sha256>.raw` e `<sha256>.json` | Bytes originais e procedência | Persistente |
| `silver/<sha256>-v7/` | Parquets de registros aceitos e em quarentena, manifesto | Persistente |
| `gold/<batch_id>-v2/` | Fatos, linhagem, quarentena e manifesto | Persistente |
| `catalog.sqlite3` | Metadados dos arquivos, tarefas, seleções ordenadas, IDs dos lotes, [histórico e progresso das execuções](observability.md) | Persistente |
| `<layer>/ingestion_runs.sqlite3` | Histórico de tentativas por camada | Persistente |
| `logs/aeroflow.jsonl` | Eventos estruturados desta raiz de dados | Rotação em 5 MiB com três cópias anteriores |
| `bronze/.ingest-stage-*/` | Cópia e metadados em preparação | Temporária |
| `silver/.silver-stage-*/duplicates.sqlite3` | Índices da fonte após atingir o gatilho de linhas ou memória | Temporária |
| `gold/.silver-stage-*/seen.sqlite3` e `rows.bin` | Índice compacto e valores das linhas, apenas quando [a cobertura não descarta cópias](architecture-decisions.md#06--deduplicação-da-gold) | Temporária |
| Conexão e visões do DuckDB | Estado das consultas e agregações | Apenas durante a sessão |

O [catálogo](../../src/aeroflow/infrastructure/catalog.py) armazena como `file_id`
o SHA-256 do arquivo original. Um `job_id` identifica uma solicitação HTTP de
processamento. A tabela `job_files` preserva a ordem e as seleções repetidas.
O `batch_id` identifica o contrato de Gold, a seleção de fontes, as cópias
repetidas e os hashes dos artefatos de Silver. Uma nova tentativa pode gerar
outra tarefa que aponta para o mesmo lote verificado. O `run_id` identifica
uma tentativa registrada em uma camada.

Localize o hash da fonte no manifesto de Gold. Use `source_sha256` e
`source_row` na linhagem para encontrar o registro original. A numeração
começa em 1 após o cabeçalho. Um campo entre aspas no CSV pode ocupar várias
linhas físicas. O manifesto e os artefatos permitem verificar o lote mesmo
sem consultar o catálogo.

## Entradas e Bronze

Obtenha os [arquivos do BTS](multi-month-validation.md#como-reproduzir-a-seleção)
separadamente. O pipeline recebe CSVs já extraídos. A função opcional
[`extract_csv`](../../src/aeroflow/ingestion/archives.py) seleciona pelo nome um
único arquivo CSV regular dentro de um ZIP, verifica o limite de bytes após a
descompactação, rejeita caminhos inseguros e nomes de dispositivos reservados
e grava o arquivo com seu nome base no destino, sem sobrescrever arquivos.
Guarde o ZIP separadamente se precisar dele.

[`ingest_local`](../../src/aeroflow/ingestion/local.py) calcula o hash da fonte,
prepara uma cópia e confere o hash da cópia, o tamanho da fonte e a data de
modificação. A [função de cópia](../../src/aeroflow/ingestion/bronze.py) publica
o objeto por meio de um link físico exclusivo. A ingestão verifica qualquer
objeto existente antes de reutilizá-lo.

O JSON armazena o nome original, a descrição, o número de bytes, o checksum,
o nome do objeto e a data e hora em UTC da primeira publicação ou recuperação
bem-sucedida. Evite informações sigilosas em nomes e descrições. Mesmo com o
mesmo nome, um arquivo com conteúdo diferente recebe outro hash. A publicação
do objeto e a dos metadados são etapas separadas. Se a segunda falhar, repita
a operação com o mesmo conteúdo para reparar o par.

## Silver v7

Dois conjuntos em memória acompanham as linhas brutas e chaves candidatas
de cada fonte. Antes de cada bloco (10.000 linhas por padrão), ambos migram
para um arquivo SQLite temporário se o bloco ultrapassar 700.000 linhas
acumuladas ou o processo já usar 512 MiB de memória residente. A checagem
ocorre entre blocos. A [decisão 07](architecture-decisions.md#07--limitar-o-crescimento-dos-índices-da-silver)
explica o espaço em disco e a limpeza.

[`build_silver`](../../src/aeroflow/validation/silver.py) verifica o objeto Bronze
e seus metadados adjacentes. Ao fim do processamento, confere novamente o hash
da fonte. Por padrão, lê os CSVs em UTF-8 em blocos de 10.000 registros. Cada
uma das 19 [colunas selecionadas](../../src/aeroflow/validation/profile.py) deve
aparecer exatamente uma vez no cabeçalho. Nomes repetidos em qualquer posição
do cabeçalho, ausência de colunas obrigatórias, codificação inválida ou erro de
leitura da estrutura do CSV interrompem o lote. As colunas extras ficam em Bronze.

### Regras dos campos

Os [esquemas Arrow](../../src/aeroflow/validation/silver_schema.py) definem os
registros aceitos e os que vão para quarentena. As
[regras de campos da v7](../../src/aeroflow/validation/silver_v7_field_rules.py)
também orientam a atribuição dos problemas de qualidade em Gold v2.

| Campos | Interpretação |
| --- | --- |
| `FlightDate` | Data obrigatória do tipo date32, lida em YYYY-MM-DD ou YYYYMMDD. |
| `Reporting_Airline`, `Flight_Number_Reporting_Airline`, `Origin`, `Dest` | Texto obrigatório. Silver remove espaços nas extremidades dos campos de texto selecionados e converte os valores para maiúsculas. |
| `Tail_Number`, `CancellationCode` | Texto opcional. Um voo cancelado pode estar sem aeronave atribuída. |
| `OriginAirportID`, `DestAirportID` | Inteiro positivo obrigatório do tipo int64 com sinal. Apenas dígitos ASCII após remover os espaços nas extremidades. Aceita zeros à esquerda. A auditoria verifica separadamente se o ID consta na tabela de referência. |
| `CRSDepTime`, `CRSArrTime`, `DepTime`, `ArrTime` | Horários programados obrigatórios e reais opcionais. De um a quatro dígitos, com parte decimal opcional composta apenas por zeros. Horários locais válidos viram minutos. 2400 corresponde a 1440 e 0000 a 0. |
| `DepDelay`, `ArrDelay`, `LateAircraftDelay` | Valor finito opcional do tipo float64. Em caso de desvio, o atraso na chegada deve estar em branco. O atraso por chegada tardia da aeronave não pode ser negativo. |
| `Cancelled`, `Diverted`, `DivReachedDest` | Valor numérico 0 ou 1 armazenado como int8. Apenas o último pode ficar em branco. Cancelamento e desvio simultâneos levam o registro à quarentena. |

Valores vazios ou com apenas espaços contam como ausentes. O texto `NA`
permanece literal. Horários inválidos, números malformados, valores não finitos,
underflow e ausência de valores obrigatórios levam à quarentena. A conversão
para ponto flutuante pode perder precisão. Os valores originais ficam em Bronze.
A [diretiva de envio de dados do BTS](https://www.bts.gov/explore-topics-and-geography/modes/aviation/number-40-technical-directive-reporting-time)
e o [dicionário de campos](https://transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ)
descrevem as convenções da fonte.

### Identidade e quarentena

Cada registro vai para um único arquivo. As contagens no manifesto devem
satisfazer `input = silver + quarantine` e `silver ≤ candidate_key_eligible ≤ input`.

- `silver.parquet` contém registros tipados com hash da fonte, posição,
  indicador de repetição exata, chave candidata e indicador de repetição da chave.
- `quarantine.parquet` preserva a procedência, o JSON bruto, todos os motivos
  detectados e informações sobre duplicatas. Se o número de campos estiver
  incorreto, preserva o cabeçalho e os valores. Sem chave candidata completa,
  a chave e o indicador de repetição ficam nulos.
- `manifest.json` registra a versão, o hash da fonte, a data e hora de criação,
  as colunas selecionadas, as contagens e os hashes dos dois Parquets.

Silver usa SHA-256 para sinalizar ocorrências posteriores dos mesmos valores
brutos do CSV na mesma ordem e mantém todas as cópias. A contagem inclui
apenas as ocorrências posteriores. Uma chave candidata separada usa o hash
da data normalizada, da companhia que reportou o voo, do número do voo,
dos códigos de origem e destino e do minuto programado de partida.
Os IDs dos aeroportos ficam fora dessa combinação. Registros diferentes podem
ter a mesma chave e uma linha em quarentena pode ter uma chave completa.
O indicador serve para revisão. Somente [Gold](gold-contract.md)
exclui duplicatas exatas entre arquivos.

Os horários isolados não permitem determinar o fuso, a mudança de data ou a
sequência de voos da aeronave. Matrículas e chaves repetidas não comprovam
propagação nem causalidade dos atrasos. Selecione uma única versão de cada
fonte e evite combinar indiscriminadamente os diretórios de Silver.

### Diagnósticos opcionais

`profile_flights` conta em memória as combinações de indicadores e os valores
em branco por grupo. Seu leitor pula linhas em branco. Silver preserva os
registros em branco na quarentena. A
[avaliação dos indicadores](../../src/aeroflow/validation/flag_checks.py)
atribui a cada campo de status um código de problema (`none`, `missing` ou
`unrecognized`). A [função opcional de particionamento](../../src/aeroflow/validation/flag_partition.py)
separa, para revisão, os registros com indicadores ausentes ou desconhecidos
daqueles com os dois indicadores ativos. Esses grupos em memória descrevem
apenas dois campos. Silver aplica todo o contrato acima.

## Publicação e recuperação

Cada camada usa o [histórico de execuções](../../src/aeroflow/infrastructure/runs.py)
e a [implementação de checksum](../../src/aeroflow/infrastructure/checksum.py)
compartilhados. Um bloqueio do sistema operacional permite um único processo
de escrita por diretório de camada. A tabela `runs` registra início, fim,
status, fonte, descrição, checksum, objeto e tipo de falha quando disponíveis.
Falhas anteriores ao bloqueio ou à inicialização do histórico podem ficar sem registro.

Silver e Gold verificam os artefatos preparados antes de renomear o diretório
no mesmo sistema de arquivos. No Windows, em caso de erros de compartilhamento
5 e 32, fazem até cinco novas tentativas, com no máximo 1,55 segundo adicional
de espera. Se o destino já existir ou ocorrer outro erro, as tentativas cessam.
Nas reexecuções, as camadas verificam hashes, contagens e esquemas publicados
antes de reutilizar os artefatos. Alterações de contrato exigem nova versão.

Falhas comuns acionam a limpeza dos arquivos de preparação. Após uma saída
inesperada, a próxima execução aceita na camada marca as tentativas anteriores
em andamento como interrompidas e remove apenas os diretórios temporários
registrados com falha ou interrupção. A API
[recupera a fila separadamente](api.md#contratos-de-entrada-e-execução).
Mantenha o catálogo e as camadas juntos em um sistema de arquivos local
confiável. A recuperação depende de bloqueios e renomeações confiáveis.
Ela não protege contra falta de energia, alterações deliberadas ou mudanças
nos arquivos durante uma leitura em andamento.

---

[API](api.md) · [CLI](cli.md) · [Gold](gold-contract.md) · [Validação trimestral](multi-month-validation.md)
