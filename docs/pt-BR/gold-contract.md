<p align="center"><a href="../../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="../en/gold-contract.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Contrato analítico de Gold v2

## Entrada e remoção de duplicatas exatas

Gold combina [pares de Bronze e Silver v7](pipeline.md) selecionados
explicitamente. Cada registro deve aparecer uma única vez no arquivo Silver
ou de quarentena correspondente, com o hash da fonte e a posição corretos.
Antes do processamento, Gold verifica os objetos Bronze, os metadados,
os manifestos de Silver, os esquemas, os hashes e as contagens. Após ler cada
fonte, verifica novamente Bronze e os hashes iniciais dos artefatos de Silver.
Os **conjuntos** de colunas das fontes devem coincidir. A ordem pode variar.

1. Consolide seleções repetidas do mesmo hash de Bronze. Preserve o número
   de cópias selecionadas na identidade do lote e no relatório de qualidade.
   Se os bytes dos artefatos de Silver diferirem para o mesmo hash de origem,
   exija registros iguais em Silver e na quarentena antes de consolidar.
2. Alinhe todas as colunas originais pelo nome e compare os valores lidos nas
   linhas aceitas. Preserve maiúsculas, minúsculas e espaços. A sintaxe das
   aspas do CSV não interfere. Um hash indexa a comparação e a sequência
   completa dos valores confirma a igualdade.
3. Mantenha a primeira ocorrência exata na ordem crescente de hash e posição
   do registro. Registre cada cópia excluída e a fonte da ocorrência mantida.
   Valores diferentes permanecem separados mesmo com a mesma chave candidata.
   Assim, uma correção pode aparecer como segundo registro. As contagens
   descrevem observações e não permitem determinar o número de voos únicos.

A [estratégia por lote](architecture-decisions.md#06--deduplicação-da-gold)
aplica essas regras automaticamente. Se as datas aceitas de cada fonte forem
disjuntas entre si e a Silver não sinalizar cópias internas, cada registro
mantém a própria procedência. Nos demais casos, a Gold usa um índice SQLite
temporário e confirma os valores em `rows.bin`. Os dois arquivos ficam na
área de preparação e não fazem parte do lote publicado. Uma falha de
integridade interrompe a publicação.

## Artefatos do lote

| Arquivo | Conteúdo |
| --- | --- |
| `facts.parquet` | Registros aceitos e mantidos |
| `lineage.parquet` | Todas as cópias aceitas, indicadores de retenção e referências aos registros mantidos |
| `quarantine.parquet` | Rejeições de Silver, separadas das populações das métricas |
| `manifest.json` | Identidades das fontes, versões, hashes de Silver, contagens por fonte e totais, hashes de Gold |

Para cada fonte e para o lote inteiro, valem `input = silver + quarantine`
e `silver = retained + excluded_exact_duplicates`. A verificação ocorre
antes da [publicação e reutilização](pipeline.md#publicação-e-recuperação).

O [registro de contratos](../../src/aeroflow/contract_versions.py) vincula
Gold v2 a Silver v7 e a [esquemas fixos de leitura](../../src/aeroflow/gold/contract_v2_schemas.py).
Isso permite ler dados verificados da v2 mesmo que o código de escrita de
Silver evolua. A criação de um lote v2 ainda exige esquemas de escrita
compatíveis. Versões sem suporte são rejeitadas.

## Medidas e dimensões de consulta

A função Python `summarize` consulta a linhagem com DuckDB e conta os
registros mantidos. A consulta lê um único arquivo Arrow explícito. Nomes
de diretório como `retained=false` e `[ab]` não podem sobrescrever colunas
nem selecionar outros lotes. As dimensões disponíveis são `date`, `weekday`
(ISO, segunda-feira = 1), `month`, `year`, `airline`, `origin_id`,
`destination_id`, `departure_hour` e `airport_id` quando se informa um papel.
Os papéis do aeroporto são origem (`origin`) e destino programado (`destination`).
Ambos permitem agrupar medidas de partida e de chegada. O resultado indica
o papel escolhido. As listas de códigos de origem e destino são descritivas
e não estabelecem identidade histórica. A rota é o par ordenado de IDs de
origem e destino. `Reporting_Airline` identifica a companhia que reportou
o voo, sem agrupar empresas por grupo econômico. `FlightDate` é a data da
fonte, sem inferência da data de chegada. Partidas programadas para 2400
aparecem em uma faixa própria, `24:00`.

Os IDs são a chave de agrupamento dos aeroportos porque os códigos podem
mudar com o tempo. Atrasos de partida agrupados por destino descrevem as
partidas previstas para aquele aeroporto de destino. Cada registro mantido
contribui uma vez por papel do aeroporto. Confira os totais de cada papel
separadamente para evitar dupla contagem.

## Taxas e classificações

| Métrica | Numerador | Denominador |
| --- | --- | --- |
| `cancellation` | Registros de cancelamento | Todos os registros mantidos |
| `diversion` | Registros de desvio | Todos os registros mantidos |
| `departure_delay` | Partidas elegíveis com `DepDelay >= 15` | Registros sem cancelamento com atraso de partida medido, inclusive desvios |
| `arrival_delay` | Chegadas elegíveis com `ArrDelay >= 15` | Registros sem cancelamento nem desvio com atraso de chegada medido |

As taxas são frações. Um denominador zero resulta em `null`. Para combinar
períodos, some os numeradores e os denominadores antes de dividir. Cada
população de atraso deve satisfazer `records = status_excluded + missing + denominator`.
Atrasos ausentes nunca contam como zero minuto.

Considere cinco registros mantidos. Há um cancelamento, um desvio com atraso
de 20 minutos na partida, dois voos sem cancelamento nem desvio com atrasos
de partida e chegada de (15, 14) e (0, 15) minutos e outro voo nessas mesmas
condições com os dois atrasos ausentes. A taxa de atraso na partida é 2/3
e a de chegada é 1/2. As taxas de cancelamento e de desvio são de 1/5 cada.
Cada medida de atraso tem um registro elegível com valor ausente.

O resultado inclui as exclusões de duplicatas exatas e os numeradores e
denominadores excluídos de cada taxa. As repetições de chave candidata na
fonte e na população selecionada têm identificações distintas. Ambas contam
linhas mantidas. O indicador da fonte considera chaves elegíveis anteriores
em Silver, inclusive em linhas em quarentena. O indicador da seleção considera
os registros mantidos de todo o lote na ordem de hash da fonte e posição da
linha, antes dos filtros da consulta. A repetição da chave, por si só, nunca
exclui uma linha.

### Distribuições de atraso

Para partidas e chegadas, `*_all_quantiles` abrange todos os atrasos elegíveis
com valor medido, inclusive os negativos. `*_delayed_quantiles` abrange os
atrasos de 15 minutos ou mais. Cada lista contém a mediana, p90, p95 e p99,
nessa ordem. Os tamanhos das amostras são `*_denominator` e `*_delayed`,
respectivamente. Os quantis usam as observações exatas em ordem e interpolação
linear no índice `p * (n - 1)`, contado a partir de zero. Os valores de atraso
e os resultados usam aritmética de ponto flutuante. Populações vazias geram
quantis nulos. O cálculo de cada grupo parte dos registros. Os percentis de
grupos diferentes nunca são somados nem usados para calcular uma média.

### Classificação

`rank_metrics` compara exatamente as frações entre numerador e denominador,
atribui a mesma posição a taxas iguais (1, 1, 3) e deixa as taxas indefinidas
sem posição. O filtro opcional de volume mínimo usa o denominador da métrica.
Cada chamada classifica toda a lista recebida. Para classificar aeroportos
por dia ou mês, divida os resultados por período e chame a função para cada
parte. Consultas agrupadas não criam grupos sem observações.

## Qualidade

`quality_report` retorna contagens por fonte e totais, exclusões de duplicatas,
repetições de chave candidata, indicadores de duplicidade na quarentena por
fonte e contagens por motivo de quarentena. Um registro pode ter vários motivos,
por isso a soma das contagens pode exceder o total em quarentena.
Para data, companhia aérea, ID de origem e ID de destino, os campos brutos
com formato válido permitem atribuições **provisórias**. Campos ausentes ou
inválidos impedem a atribuição. Uma linha com número incorreto de campos
impede a atribuição nas quatro dimensões. Essas verificações não comprovam a
veracidade dos valores nem conferem os IDs em uma tabela de referência.
Cada dimensão deve fechar separadamente com o total em quarentena. Somar as
dimensões como registros independentes contaria o mesmo registro várias vezes.
A atribuição de qualidade em Gold v2 usa as regras de Silver v7 em
`silver_v7_field_rules.py`. Alterações futuras de Silver devem preservar
esses resultados de Gold v2.

## Uso em Python

```python
from pathlib import Path

from aeroflow.gold.query import rank_metrics
from aeroflow.gold.session import GoldSession
from aeroflow.pipeline import run_pipeline

result = run_pipeline(Path("path/to/flights.csv"), Path("data"), "BTS monthly CSV")
with GoldSession(result.gold) as session:
    airports = session.summarize(("airport_id",), airport_role="origin")
    ranking = rank_metrics(airports, "departure_delay", minimum_denominator=100)
    by_route = session.summarize(("origin_id", "destination_id"))
    quality = session.quality_report()
```

A [API REST](api.md) e a [CLI](cli.md) usam os mesmos cálculos.
`GoldSession` verifica o lote ao abrir a sessão e reutiliza uma conexão DuckDB.
Mantenha os arquivos do lote inalterados até fechar a sessão. A sessão não
oferece isolamento por snapshot e não pode ser compartilhada entre threads.
Fora da sessão, `summarize` e `quality_report` verificam o lote a cada chamada.

## Resultados tipados e auditoria mensal

Os [tipos de resultado](../../src/aeroflow/gold/results.py) descrevem as chaves
dos dicionários existentes. `SummaryRow` contém medidas obrigatórias e
dimensões de agrupamento opcionais. O papel do aeroporto aparece quando
solicitado. Populações vazias podem produzir listas de códigos, taxas e
quantis nulos. A classificação de linhas de resumo retorna `RankedRow` com
posição que pode ser nula. A função de classificação também aceita os
dicionários parciais originais. `QualityReport` associa cada hash e o total
geral a `QualityCounts`. Todos os resultados continuam sendo dicionários
comuns em chamadas avulsas e em sessões.

[`audit_months`](../../src/aeroflow/gold/audit.py) verifica um lote Gold e uma
tabela de aeroportos do BTS fornecida explicitamente. Os meses das observações
mantidas devem corresponder exatamente ao conjunto solicitado. Use o primeiro
dia de cada mês. A auditoria confere as populações de atraso, os denominadores,
o comportamento das taxas nulas, as somas mensais das medidas inteiras e a
coerência com o relatório de qualidade. A consulta geral recalcula taxas e
percentis sobre toda a seleção. Um arquivo de referência inválido, meses
inesperados ou totais inconsistentes fazem a auditoria falhar. O lote
permanece disponível para diagnóstico.

A auditoria informa os dias distintos observados, IDs desconhecidos de origem
e destino, mudanças das correspondências entre códigos e IDs nos dois sentidos,
divergências nos códigos de cancelamento, resultados de desvio preenchidos em
voos sem desvio e cancelamentos com atraso de partida registrado. Essas
observações não alteram a aceitação em Silver nem as populações de Gold.
As datas inicial e final observadas para cada correspondência valem apenas
para essa seleção. O hash da referência identifica a tabela usada para
verificar a presença dos IDs, sem comprovar validade histórica. Um mês com
todas as linhas em quarentena fica ausente da seleção mantida. As contagens
de quarentena e atribuições provisórias permanecem separadas das métricas
mensais. Consulte o [exemplo completo](multi-month-validation.md).

---

[API](api.md) · [CLI](cli.md) · [Pipeline](pipeline.md) · [Validação trimestral](multi-month-validation.md)
