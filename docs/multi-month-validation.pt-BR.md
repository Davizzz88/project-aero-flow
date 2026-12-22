<p align="center"><a href="../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="multi-month-validation.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Validação de vários meses — julho a setembro de 2026

## Como reproduzir a seleção

O [dicionário de dados do BTS para companhias aéreas](https://transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ)
descreve os campos de entrada. Salve os ZIPs originais de
[julho](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2026_7.zip),
[agosto](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2026_8.zip)
e [setembro](https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2026_9.zip)
em `data/bts-2026/`. Salve a [tabela de IDs de aeroportos](https://www.transtats.bts.gov/Download_Lookup.asp?Y11x72=Y_NVecbeg_VQ)
como `airport-lookup` no mesmo diretório. Nesta execução, a tabela tinha
as duas colunas `Code,Description` e 6.923 IDs únicos. A tabela pode mudar
com o tempo.

Execute o exemplo na raiz do projeto com o ambiente Python sincronizado.
Ele preserva os ZIPs e reutiliza os CSVs já extraídos localmente. Compare
os hashes SHA-256 com os da tabela abaixo para identificar os arquivos
exatos usados nesta validação.

```python
from datetime import date
from pathlib import Path

from aeroflow.gold.audit import audit_months
from aeroflow.ingestion.archives import extract_csv
from aeroflow.pipeline import PipelineInput, run_pipeline_many

root = Path("data/bts-2026")
months = [date(2026, m, 1) for m in (7, 8, 9)]
inputs = []
for month in months:
    stem = "On_Time_Reporting_Carrier_On_Time_Performance_"
    suffix = f"_{month.year}_{month.month}"
    archive = root / f"{stem}1987_present{suffix}.zip"
    member = f"{stem}(1987_present){suffix}.csv"
    source = root / member
    if not source.exists():
        extract_csv(archive, member, root, max_bytes=400_000_000)
    origin = f"https://transtats.bts.gov/PREZIP/{archive.name} | {member}"
    inputs.append(PipelineInput(source, origin))

result = run_pipeline_many(inputs, root)
report = audit_months(result.gold, months, root / "airport-lookup")
print(report.batch_id, report.quality["total"])
for row in report.months:
    print(row["month"], row["records"], row["departure_delay_rate"])
print(report.checks, report.code_variations)
```

| Mês | SHA-256 do CSV extraído |
| --- | --- |
| Julho | `8bfb524f10ae2c30048e91f4cf1e4910dadca217eb68b9b12b5ac16ab3bf4c34` |
| Agosto | `a5e1f6db4d53d5c924edc4e75d0b5615e101bf7b8dfc64ba832e4901968bd2e6` |
| Setembro | `9bcf78608eb40b96a91385903183184bdd07aef5ffe233ea83bf286e7aa59253` |

## Observações sobre os três arquivos

Os cabeçalhos dos CSVs continham 110 campos cada, na mesma ordem. Todos os
registros tinham o número esperado de campos e uma data de voo no mês indicado
pelo arquivo. Os 92 dias estavam representados. Cada lote Silver v7 teve zero
registros em quarentena, zero duplicatas exatas e zero chaves candidatas repetidas.

| Período | Registros | Cancelamentos | Desvios | Partidas com atraso / medidas | Chegadas com atraso / medidas |
| --- | ---: | ---: | ---: | ---: | ---: |
| Julho | 631.970 | 16.530 | 3.402 | 180.564 / 615.440 (29,34%) | 173.461 / 612.038 (28,34%) |
| Agosto | 608.389 | 11.313 | 2.869 | 159.617 / 597.076 (26,73%) | 159.636 / 594.207 (26,87%) |
| Setembro | 570.266 | 4.864 | 1.811 | 129.154 / 565.402 (22,84%) | 128.833 / 563.591 (22,86%) |
| Trimestre | 1.810.625 | 32.707 | 8.082 | 469.335 / 1.777.918 (26,40%) | 461.930 / 1.769.836 (26,10%) |

O cálculo trimestral usa a soma dos numeradores e a soma dos denominadores.
Um voo desviado pode entrar na população de partidas. A população de chegadas
exclui cancelamentos e desvios. Consulte o [contrato de Gold](gold-contract.pt-BR.md)
para entender o limite de 15 minutos, os critérios de elegibilidade e os percentis.

## Sobreposição controlada

Os meses originais não se sobrepõem. Para testar duplicatas entre arquivos,
uma execução separada selecionou os primeiros 3.000 registros de cada mês.
O arquivo A usou as posições de 1 a 2.000 e o B, de 1.001 a 3.000. No arquivo B,
a ordem das colunas e dos respectivos valores foi invertida. Gold manteve
9.000 das 12.000 entradas, excluiu exatamente 3.000 duplicatas e vinculou
cada registro excluído à fonte com o menor hash. Esses arquivos derivados
eram temporários e ficaram fora do trimestre.

## Verificação de 20 de dezembro de 2026

Gold v2 manteve os 1.810.625 registros. Não houve duplicatas exatas nem chaves
candidatas repetidas na seleção mantida. A inversão da ordem das entradas
reutilizou o mesmo lote. A verificação cobriu todas as linhas de fatos e de
linhagem, suas referências às fontes mantidas e os hashes das três entradas.
Uma leitura independente dos CSVs em Python reproduziu as contagens e os
quatro quantis de partida e chegada, por mês e no total, dentro da tolerância
de ponto flutuante. Isso valeu tanto para a população com todos os valores
medidos, inclusive negativos, quanto para a de atrasos de pelo menos 15 minutos.
Os totais também coincidiram para 6.263 rotas, 12 companhias que reportaram
voos e 354 aeroportos em cada papel.

Todos os IDs de aeroportos constavam na referência. Nesses arquivos, o ID 14027
tinha o código PBI de 1º a 31 de julho e DJT de 1º de agosto a 30 de setembro.
O agrupamento por ID reuniu seus 6.061 registros de origem e 6.062 de destino
dentro de cada papel. As datas refletem as observações nos arquivos e não
estabelecem um histórico oficial de vigência dos códigos.

Houve 1.065 voos cancelados com atraso de partida preenchido em julho,
658 em agosto e 212 em setembro. Os 1.935 permaneceram na população de
cancelamentos e ficaram fora das duas taxas de atraso. A auditoria não
encontrou divergências nos códigos de cancelamento nem resultados de desvio
em registros de voos sem desvio.

- O SHA-256 da tabela de aeroportos é `f92b5c2b90620432e020ee8a700c825acdf6ee8d306a8e815e79b13a80664ab7`.
- O ID do lote Gold é `4da6268a5cd89918a1a7b0f6e5a5617902a6a5e2c3f419fdf964f1acc74a7991`.
- O relatório local fica em `data/bts-2026/audit-4da6268a5cd8.json`. O Git
  ignora os dados originais, os lotes gerados e esse relatório. O exemplo
  acima retorna o relatório em memória.

## Validação da API REST

Em 21 de dezembro de 2026, um servidor Uvicorn local iniciou com uma raiz
de dados temporária vazia. Cada um dos três CSVs originais foi enviado por
`POST /api/v1/files`. Uma única requisição `POST /api/v1/jobs` selecionou
os três IDs retornados. O servidor respondeu com HTTP 202. A tarefa saiu do
estado pendente, passou por Silver e Gold e foi concluída. O processamento
após o envio levou 22 minutos e 30 segundos. O banco de dados temporário de
deduplicação ultrapassou 2,6 GB durante o processamento de Gold.

O ID resultante coincidiu com o do lote auditado acima. O resultado geral,
as três linhas mensais e o relatório completo de qualidade coincidiram com o
JSON da auditoria dos 1.810.625 registros mantidos. Após reiniciar o Uvicorn
na mesma raiz, o histórico de tarefas e os vínculos com as três fontes
continuaram disponíveis. As consultas retornaram 12 companhias aéreas,
354 aeroportos de origem e 6.263 rotas classificadas, sem novo envio.
A raiz de dados temporária foi removida em seguida.

---

[API](api.pt-BR.md) · [CLI](cli.pt-BR.md) · [Pipeline](pipeline.pt-BR.md) · [Gold](gold-contract.pt-BR.md)
