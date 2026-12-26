<p align="center"><a href="../../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="../en/architecture-decisions.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Decisões de arquitetura

A [decisão 06](#06--deduplicação-da-gold) explica como a Gold escolhe a estratégia de deduplicação por lote.

[Pipeline](pipeline.md) · [CLI](cli.md) · [API REST](api.md) · [Contrato de Gold](gold-contract.md) · [Validação trimestral](multi-month-validation.md) · [CI](ci.md) · [Observabilidade](observability.md)

## 01 · Preservar os bytes originais em Bronze

O fornecedor pode corrigir um CSV mensal e manter o nome do arquivo.
Sobrescrever a versão anterior romperia o vínculo entre um relatório já
publicado e os registros usados no cálculo.

A [ingestão](../../src/aeroflow/ingestion/local.py) usa o SHA-256 dos bytes
para nomear o objeto em Bronze. Antes de reutilizar um objeto, verifica seu
conteúdo. Se os bytes mudarem, as duas versões continuam disponíveis.
Com `source_sha256` e `source_row`, é possível partir de Gold e localizar
a observação original, inclusive os campos que Silver deixou de fora.

**Custo e limite.** Versões distintas ocupam espaço em disco. Quem processa
os dados precisa escolher a versão de cada período. O código de escrita
garante a imutabilidade nas operações do pipeline. Quem tem acesso ao
sistema de arquivos ainda pode modificar o conteúdo, daí a importância
da verificação.

**Verificação.** O [teste de ingestão](../../tests/test_local_ingestion.py)
importa `flights.csv` duas vezes, altera o conteúdo e importa o arquivo de
novo. As duas primeiras chamadas reutilizam o mesmo objeto. A terceira
preserva ambas as versões.

## 02 · Compartilhar o pipeline entre a CLI e a API REST

Um relatório gerado no terminal e outro solicitado por HTTP devem coincidir
quando usam a mesma seleção e os mesmos contratos. Com duas implementações,
teríamos de sincronizar as regras de ordenação, retomada e tratamento de
duplicatas sempre que alguma delas mudasse.

A CLI chama o Python diretamente. Publica os arquivos locais em Bronze e os
encaminha para [`process_bronze`](../../src/aeroflow/pipeline.py). A API publica
Bronze durante o envio. O [worker](../../src/aeroflow/jobs.py) chama a mesma
função ao executar a tarefa. Ambos os caminhos preparam Silver por fonte e
consolidam a seleção em um único lote Gold.

**Custo e limite.** Os limites HTTP, o estado da fila e os erros síncronos do
terminal ficam nas respectivas interfaces. Compartilhar código não sincroniza
arquivos entre máquinas. Para enxergar imediatamente os lotes publicados pela
CLI, configure a API com escrita na mesma raiz de dados.

**Verificação.** O [teste de integração](../../tests/test_api_processing.py)
publica um lote pela CLI com a API em execução. Em seguida, envia o ID do
mesmo arquivo por HTTP e confere se os dois caminhos retornam o mesmo ID de lote.

## 03 · Persistir arquivos Parquet e consultá-los com DuckDB

Hoje uma análise pode agrupar voos por companhia e amanhã, por rota.
Guardar apenas resumos exigiria prever todas as combinações de filtros e
agrupamentos. Interpretar o CSV a cada consulta também repetiria parte do
trabalho de Silver.

O Parquet armazena dados tipados em colunas. Para cada lote verificado, a
[camada de consulta](../../src/aeroflow/gold/lineage.py) usa o Arrow para
registrar o arquivo específico `lineage.parquet` em uma conexão DuckDB
dentro do próprio processo. A linhagem inclui as cópias excluídas. Assim,
uma consulta pode contar as observações mantidas e informar as exclusões
ao mesmo tempo. O SQLite guarda o estado operacional, como tarefas e IDs de
arquivos.

**Custo e limite.** O projeto dispensa um servidor analítico separado.
Os arquivos precisam permanecer estáveis durante as consultas.
Uma [`GoldSession`](../../src/aeroflow/gold/session.py) verifica o lote uma vez
e reutiliza a conexão. Reabra a sessão para verificar os arquivos novamente.
A sessão não oferece isolamento por snapshot.

**Verificação.** Os [testes de sessão](../../tests/test_gold_prepare.py)
comparam os resultados da sessão com os das consultas avulsas e verificam
em que momento o sistema detecta alterações nos artefatos.

## 04 · Usar a repetição da chave candidata como sinal para revisão

A chave candidata reúne data, companhia que reportou o voo, número do voo,
códigos de origem e destino e minuto programado de partida. Duas observações
podem coincidir nesses seis campos e apresentar atrasos diferentes.
Escolher uma delas pela ordem de chegada dos dados poderia alterar uma taxa
sem deixar claro o motivo.

Silver sinaliza a repetição e mantém as duas observações.
[Gold](../../src/aeroflow/gold/prepare.py) alinha pelo nome todas as colunas
originais, inclusive as que ficaram fora de Silver. Só exclui uma cópia
aceita quando todos os valores lidos do CSV coincidem. A linhagem vincula
cada cópia excluída à observação mantida.

**Custo e limite.** Uma correção pode permanecer ao lado de uma observação
anterior. As contagens representam observações mantidas. Para contar voos
únicos seria necessário um identificador confiável de voo ou uma regra para
resolver revisões.

**Verificação.** Um [teste de Silver](../../tests/test_silver.py) mantém duas
linhas com a mesma chave e valores de `DepDelay` iguais a `-8` e `12`.
Um [teste de Gold](../../tests/test_gold_prepare.py) inverte a ordem das colunas
e altera um campo extra. Apenas a cópia exata fica fora da contagem.

## 05 · Separar a quarentena dos registros aceitos

A ausência do ID de um aeroporto ou um indicador de cancelamento inválido
pode alterar um denominador. Descartar a linha em silêncio oculta o problema.
Atribuir um valor por suposição pode distorcer a comparação entre aeroportos
ou companhias.

[Silver](../../src/aeroflow/validation/silver.py) grava os registros aceitos em
`silver.parquet` e os rejeitados em `quarantine.parquet` com procedência,
valores brutos e motivos. Em um lote concluído, `input = silver + quarantine`.
Os [relatórios de qualidade de Gold](../../src/aeroflow/gold/quality.py)
contabilizam as rejeições separadamente das cópias exatas excluídas após a
validação.

**Custo e limite.** Os indicadores descrevem a população mantida. Confira as
rejeições antes de comparar períodos, sobretudo quando uma fonte concentra
muito mais rejeições. Uma linha pode ter vários motivos. Erros na estrutura
do CSV ou um cabeçalho inválido ainda podem interromper o lote inteiro.

**Verificação.** O [teste de conciliação](../../tests/test_silver.py) lê cinco
linhas. Silver aceita quatro, incluindo uma repetição exata, e envia uma para
a quarentena com vários erros. Contar cada motivo como uma linha rejeitada
superestimaria a perda.

## 06 · Deduplicação da Gold

**Decisão.** A [Gold](../../src/aeroflow/gold/dedup.py) verifica a cobertura
de datas (6) e usa o índice compacto com confirmação exata (3) quando há
possibilidade de cópias. O particionamento mensal (7) segue em avaliação.

No [benchmark anual](annual-benchmark.md#como-interpretar-os-experimentos),
a Gold consumiu 91,69% do tempo inicial. Ela indexou 7.001.619 linhas e não
excluiu nenhuma. Os 12 arquivos de 2025 permitem evitar esse trabalho porque
suas datas são disjuntas e a Silver não indicou duplicatas internas.

### Escolha por lote

A função [prepare_gold](../../src/aeroflow/gold/prepare.py) decide após verificar as fontes,
consolidar seleções repetidas e verificar se já existe um lote reutilizável.
CLI, API e Python continuam chamando o mesmo pipeline. Nenhum parâmetro ou
passo manual adicional é necessário.

| Condição | Comportamento |
| --- | --- |
| Já existe um lote válido com a mesma identidade | Reutilizar o lote verificado. |
| Datas disjuntas entre fontes, sem alertas internos no manifesto e nas linhas da Silver | Cada linha aceita mantém o próprio arquivo e posição. Dispensar o índice. |
| Data compartilhada, alerta interno ou evidência insuficiente em entradas válidas | Comparar o lote inteiro pelo índice compacto. Manter o arquivo auxiliar apenas durante a execução. |
| Falha de integridade, procedência, esquema ou leitura | Interromper o processamento e descartar os temporários antes de publicar. |

Uma cópia exata precisa ter a mesma data. Datas iguais só indicam que a
comparação pode ser necessária. O hash localiza candidatos e a igualdade de
todos os valores originais alinhados pelo cabeçalho confirma a cópia. A menor
dupla de hash da fonte e posição continua definindo a ocorrência mantida.
Ambos os caminhos preservam a quarentena e as verificações de Bronze e Silver
antes e depois da leitura, conforme o [contrato Gold v2](gold-contract.md).

### Por que separar as partições

O protótipo incremental reaproveitou meses por referências em memória. A
Gold v2 verifica e [publica o diretório](../../src/aeroflow/infrastructure/runs.py)
com um manifesto e três Parquets. A [leitura da linhagem](../../src/aeroflow/gold/lineage.py)
e o [relatório de qualidade](../../src/aeroflow/gold/quality.py) abrem arquivos
específicos. Consolidar os meses nesses arquivos acrescenta uma reescrita
ainda sem medição. Publicar referências exigiria definir um manifesto
versionado, atualizar os leitores e preservar partições usadas por lotes antigos.
Reavaliar essa escolha quando houver medições de atualizações frequentes
incluindo publicação, recuperação após falha e leitura de lotes anteriores.

### Evidências e limites

Na [comparação das três configurações](annual-benchmark.md#comparação-das-três-configurações),
C superou B nos 24 pares com cópias. Ambas dispensam o índice quando a
cobertura permite. O custo do arquivo auxiliar se justificou nos cenários
com sobreposição testados.

Na [rodada anual integrada](annual-benchmark.md#validação-anual-da-configuração-c),
a Gold dispensou o índice nos 12 arquivos de 2025. O pipeline passou de
2 h 32 min 16 s para 15 min 30 s e preservou os hashes dos três Parquets.
O pico de RAM amostrado subiu 65,77 MB. O lote anual não mede o desempenho
do índice compacto em grande escala.

Os [testes de equivalência](../../tests/test_benchmark_gold_dedup.py) comparam
o resultado com a chave original `(hash, raw)` do SQLite. Incluem datas
comuns sem cópias, duplicatas internas e entre fontes, colunas reordenadas
e quarentena. Outros casos exercitam colisões simuladas e
[recuperação após falha](../../tests/test_benchmark_year.py). A escolha aparece
nos [logs](observability.md) e não altera a identidade do lote.

## 07 · Limitar o crescimento dos índices da Silver

**Decisão.** Manter os dois [índices](../../src/aeroflow/validation/silver_index.py)
em memória por fonte. Antes de cada bloco, migrar os dois conjuntos uma única
vez para SQLite se o próximo bloco ultrapassar 700.000 registros de entrada
ou se o processo atingir 512 MiB de RSS. A migração inclui as linhas anteriores
da quarentena com chaves válidas. Outros trabalhos no mesmo processo podem
antecipá-la. Um bloco ou a transferência em si podem ultrapassar o gatilho.

**Custo.** Evitamos duas operações de banco por linha elegível nos arquivos
menores. Arquivos grandes exigem espaço temporário na área de preparação da
Silver. O [ensaio de escala](annual-benchmark.md#memória-escala-e-paralelismo)
com 5 milhões de linhas usou 1,22 GB no arquivo principal do SQLite. A Silver
remove esse arquivo antes de renomear a pasta. O diário de execuções persiste.
O pipeline de produção continua sequencial.

**Contrato.** As [conversões de formatos comuns do BTS](../../src/aeroflow/validation/silver_rows.py)
reutilizam o codificador JSON e caches limitados. Valores fora desses formatos
passam pela validação completa da Silver v7. Ambos os caminhos compartilham as
regras entre campos. A Silver mantém as repetições de chaves e cópias exatas.

## 08 · Dispensar a janela analítica para chaves únicas

Ao [abrir uma conexão](../../src/aeroflow/gold/lineage.py), o DuckDB confere
as chaves candidatas do lote verificado inteiro antes dos filtros. Se cada
partição tiver uma linha, sua posição será 1. Qualquer repetição, inclusive
duas chaves nulas, preserva a janela ordenada para o lote inteiro.
A verificação mantém os arquivos Gold intactos e preserva todas as linhas.

O custo é um agrupamento por conexão, compartilhado pelas consultas da sessão.
Os [quatro perfis de consulta](annual-benchmark.md#diagnóstico-final-das-consultas)
mostram o ganho para chaves únicas. Com repetições, há o custo da verificação
e do cálculo completo. O lote deve permanecer imutável durante a sessão.
