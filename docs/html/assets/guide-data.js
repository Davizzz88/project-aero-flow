"use strict";

// Classic scripts work directly from disk. Keep contract identifiers shared across locales.
const pt = document.documentElement.lang === "pt-BR";
const t = (english, portuguese) => (pt ? portuguese : english);
const modes = [t("REST API", "API REST"), "CLI", "Python"];
const names = [
  t("BTS source", "Fonte BTS"),
  t("Input", "Entrada"),
  "Bronze",
  "Silver",
  "Gold",
  "DuckDB",
  t("Reports", "Relatórios"),
];
const lifetimes = [
  t("Persistent", "Persistente"),
  t("Temporary", "Temporário"),
  t("In memory", "Em memória"),
  t("User-managed", "Do usuário"),
];
const monitoring = t("Observability", "Observabilidade");
const columns = [
  "FlightDate",
  "Reporting_Airline",
  "Flight_Number_Reporting_Airline",
  "Tail_Number",
  "Origin",
  "Dest",
  "OriginAirportID",
  "DestAirportID",
  "CRSDepTime",
  "DepTime",
  "DepDelay",
  "CRSArrTime",
  "ArrTime",
  "ArrDelay",
  "Cancelled",
  "CancellationCode",
  "Diverted",
  "DivReachedDest",
  "LateAircraftDelay",
];
const rootInfo = t(
  "Use %--data-root% in the CLI, %data_root% in Python and %AEROFLOW_DATA_ROOT% on the server. Point them at the same folder to share the catalog. For read-only access, set only %AEROFLOW_BATCH% to an existing Gold directory.",
  "Use %--data-root% na CLI, %data_root% em Python e %AEROFLOW_DATA_ROOT% no servidor. Aponte para a mesma pasta para compartilhar o catálogo. Para acesso somente leitura, configure apenas %AEROFLOW_BATCH% com o diretório Gold existente.",
);

const stages = [
  {
    title: t("Source files", "Origem dos arquivos"),
    intro: t(
      "The US Bureau of Transportation Statistics (BTS) publishes historical flight data.",
      "O Bureau of Transportation Statistics (BTS) publica os dados históricos de voos dos EUA.",
    ),
    input: t(
      "Choose a monthly On-Time Reporting Carrier On-Time Performance file, usually distributed as a ZIP.",
      "Um arquivo mensal do conjunto On-Time Reporting Carrier On-Time Performance, geralmente distribuído em ZIP.",
    ),
    processing: t(
      "Download and extract the CSV. In Python, %extract_csv% extracts one named member, checks its path and enforces an uncompressed size limit.",
      "Você baixa o ZIP e extrai o CSV por conta própria. Em Python, %extract_csv% extrai um membro nomeado, valida o caminho e aplica um limite de bytes.",
    ),
    output: t(
      "A local UTF-8 CSV with unique column names. Silver selects 19 required columns and accepts extra fields. The airport lookup is required only for the extended monthly audit.",
      "CSV local UTF-8 com cabeçalho único. O contrato seleciona 19 colunas e aceita campos adicionais. O arquivo de referência de aeroportos só é obrigatório para a auditoria mensal ampliada.",
    ),
    source: "ingestion/archives.py · validation/profile.py",
    note: t(
      "Keep the original download. AeroFlow starts with extracted CSVs.",
      "O AeroFlow não busca dados automaticamente. O usuário escolhe a fonte e preserva o arquivo baixado.",
    ),
  },
  {
    title: t("File selection", "Recebimento e seleção"),
    intro: t(
      "Your interface determines how to submit the CSV and monitor processing.",
      "A interface decide como o arquivo entra e como acompanhar a execução.",
    ),
  },
  {
    title: "Bronze",
    intro: t(
      "Keep the original bytes and record provenance.",
      "Preserva os bytes originais e registra a procedência do arquivo.",
    ),
    input: t(
      "A local CSV and a source description. HTTP upload creates a temporary copy. The CLI and Python read the specified path.",
      "Um CSV local e sua descrição de origem. A API usa uma cópia temporária do upload. A CLI e o Python leem o caminho informado.",
    ),
    processing: t(
      "%ingest_local% computes SHA-256, copies the bytes, checks integrity and compares file size and modification time before publication.",
      "%ingest_local% calcula o SHA-256, copia e confere o conteúdo. Também compara o tamanho e a data de modificação antes de publicar a cópia.",
    ),
    output: t(
      "The %.raw% file contains the original bytes. The JSON records the first filename, description, size, UTC timestamp and checksum. The checksum is the %file_id%.",
      "O arquivo %.raw% contém os mesmos bytes do CSV. O JSON guarda nome original, descrição, tamanho, data UTC e checksum. O identificador %file_id% corresponde ao SHA-256.",
    ),
    source: "ingestion/local.py · ingestion/bronze.py",
    note: t(
      "Identical content reuses the same object and original metadata. Each recorded attempt has its own journal entry.",
      "Dois arquivos com conteúdo idêntico reutilizam a mesma cópia e os primeiros metadados. Cada tentativa aceita gera um registro no diário.",
    ),
  },
  {
    title: "Silver · v7",
    intro: t(
      "Convert each source to typed records and separate rows that need review.",
      "Converte cada fonte em registros tipados e separa as linhas que exigem revisão.",
    ),
    input: t(
      "A verified Bronze object with its adjacent JSON and all 19 required columns.",
      "Um objeto Bronze verificado, com o JSON adjacente e as 19 colunas obrigatórias no cabeçalho.",
    ),
    processing: t(
      "%build_silver% processes 10,000 rows per block by default. It parses dates, times in minutes, IDs, flags and delays, preserves row numbers and marks duplicates.",
      "%build_silver% processa blocos de 10 mil linhas por padrão. Converte datas, horários em minutos, IDs, indicadores e atrasos. Mantém a posição original e sinaliza repetições.",
    ),
    output: t(
      "Accepted rows go to %silver.parquet%. Rejections, raw values and reasons go to %quarantine.parquet%. The manifest records the schema, counts and hashes.",
      "Linhas aceitas em %silver.parquet%. Linhas rejeitadas em %quarantine.parquet% com valores originais e motivos. O manifesto registra esquema, totais e hashes.",
    ),
    source: "validation/silver.py · silver_rows.py · silver_index.py",
    note: t(
      "An invalid airport ID sends a row to quarantine. A missing column or broken CSV structure can stop publication for the entire source.",
      "Uma linha com ID de aeroporto inválido vai para quarentena. Um cabeçalho obrigatório ausente ou erro de sintaxe CSV pode impedir a publicação de toda a fonte.",
    ),
  },
  {
    title: "Gold · v2",
    intro: t(
      "Combine the selection and trace each record to its source.",
      "Consolida a seleção de fontes e mantém a origem de cada registro.",
    ),
    input: t(
      "One or more matching Bronze and Silver v7 pairs. An HTTP job starts from previously published Bronze files. You can combine several months.",
      "Um ou mais pares Bronze + Silver v7. A solicitação HTTP parte dos arquivos já publicados em Bronze. A seleção aceita vários meses.",
    ),
    processing: t(
      "%prepare_gold% compares all original values by column name. For accepted exact copies, the first in source hash and row order wins. A repeated candidate key alone never removes a row.",
      "%prepare_gold% compara todos os campos originais por nome de coluna. Para duplicatas exatas aceitas, retém a primeira por hash da fonte e posição. Chaves de voo repetidas sozinhas não eliminam linhas.",
    ),
    output: t(
      "The %batch_id% identifies the selection, versions and artifacts. The batch contains facts, lineage, quarantine and a manifest. The catalog records publication.",
      "O %batch_id% identifica a seleção, as versões e os artefatos. O lote inclui fatos, linhagem, quarentena e manifesto. O catálogo registra a publicação.",
    ),
    source: "gold/prepare.py · infrastructure/catalog.py",
    note: t(
      "Repeated selections preserve the copy count and count the content once. Different source column sets prevent consolidation.",
      "Selecionar o mesmo arquivo várias vezes preserva a quantidade de seleções e conta o conteúdo uma vez. Conjuntos de colunas diferentes impedem a consolidação.",
    ),
  },
  {
    title: t("Query with DuckDB", "Consulta com DuckDB"),
    intro: t(
      "Read the selected local Parquet files.",
      "O mecanismo de consulta lê os Parquets locais do lote escolhido.",
    ),
    input: t(
      "A Gold batch, dimensions, filters, inclusive date range and, for airports, the origin or scheduled destination role.",
      "Um lote Gold, dimensões, filtros, intervalo de datas inclusivo e, para aeroportos, o papel de origem ou destino programado.",
    ),
    processing: t(
      "%GoldSession% verifies identity, integrity and counts on opening. DuckDB queries a temporary view of %lineage.parquet% and computes rates on retained rows. Quality checks also read quarantine.",
      "%GoldSession% verifica identidade, integridade e contagens ao abrir. O DuckDB consulta %lineage.parquet% com uma visão temporária e calcula métricas sobre os registros retidos. A qualidade também lê a quarentena.",
    ),
    output: t(
      "Summary rows, counts, rates, quantiles or a quality report. The API ranks the full result before pagination.",
      "Linhas de resumo, contagens, taxas, percentis ou relatório de qualidade. O ranking ordena os grupos antes de paginar a resposta.",
    ),
    source: "gold/session.py · gold/lineage.py · gold/query.py",
    note: t(
      "Gold stays on disk. The SQL connection and view last for the session. Each analytical HTTP request opens its own session.",
      "Os arquivos Gold permanecem após a consulta. A conexão e a visão SQL duram só a sessão. Cada requisição analítica abre sua própria sessão.",
    ),
  },
  {
    title: t("Indicators and reports", "Indicadores e relatórios"),
    intro: t("The caller receives query results.", "O resultado chega ao consumidor que fez a consulta."),
    input: t(
      "Request an overall summary or group by airline, airport, route or time. You can also query rankings and quality.",
      "Um resumo geral ou agrupado por companhia, aeroporto, rota ou tempo. Também é possível consultar rankings e qualidade.",
    ),
    processing: t(
      "Rates are fractions. A delay starts at 15 minutes. API pages contain %batch_id%, %total%, %limit%, %offset% and %items%. Quality includes %sources% and %total%.",
      "As taxas são frações. Atraso significa 15 minutos ou mais. A API pagina os grupos e informa %batch_id%, %total%, %limit%, %offset% e %items%. A qualidade contém %sources% e %total%.",
    ),
    output: t(
      "The API returns JSON, the CLI writes JSON and Python returns objects. Explicitly export a response to keep a separate report.",
      "A API responde em JSON. A CLI imprime JSON no terminal e o Python devolve objetos. Salve a resposta explicitamente se quiser manter um relatório independente.",
    ),
    source: "api/routes.py · cli.py · gold/results.py",
    note: t(
      "These metrics describe historical observations. Explore the quarterly audit in the case study.",
      "Resultados históricos descrevem observações do lote. O sistema não faz previsões. A página Exemplo real mostra os cálculos da auditoria trimestral.",
    ),
  },
];

const modesText = [
  {
    input: t(
      "One CSV per HTTP upload. Send each month to %POST /api/v1/files% via Swagger or another client.",
      "Um CSV por envio HTTP. Envie cada mês em %POST /api/v1/files% pelo Swagger ou por outro cliente.",
    ),
    processing: t(
      "The server checks the filename, size, header and presence of data. It publishes Bronze from a temporary copy. Select 1–100 IDs with %POST /jobs%.",
      "O servidor limita a requisição e confere nome, tamanho, cabeçalho e presença de dados. A Bronze recebe a cópia temporária. Depois do upload, escolha de 1 a 100 IDs em %POST /jobs%.",
    ),
    output: t(
      "The upload returns %file_id%. Submitting the job returns HTTP 202 and %job_id%. Poll %GET /jobs/{job_id}% until completion, failure or interruption.",
      "O envio devolve %file_id%. O pedido retorna HTTP 202 e %job_id%. Consulte %GET /jobs/{job_id}% até o término, falha ou interrupção.",
    ),
    source: "api/processing.py · jobs.py",
    hint: t("HTTP upload · SQLite queue · local worker", "Entrada por HTTP · Fila local em SQLite"),
  },
  {
    input: t(
      "One or more %--source% paths and optional descriptions. %--data-root% defaults to %data/%.",
      "Um ou mais caminhos locais em %--source% e descrições opcionais. A raiz vem de %--data-root%, com padrão %data/%.",
    ),
    processing: t(
      "%aeroflow pipeline% calls Python directly. You can also run %ingest%, %silver% and %gold% separately.",
      "%aeroflow pipeline% chama Python diretamente. Também é possível executar %ingest%, %silver% e %gold% separadamente.",
    ),
    output: t(
      "The CLI prints Bronze, Silver and Gold paths as JSON. Exit codes are 0 for success, 1 for a processing error and 2 for invalid usage.",
      "A CLI imprime em JSON os caminhos de Bronze, Silver e Gold. O processo termina com código 0 em sucesso, 1 em falha ou 2 em uso inválido.",
    ),
    source: "cli.py · pipeline.py",
    hint: t("Local path · Synchronous · No HTTP", "Caminho local · Síncrono · Sem HTTP"),
  },
  {
    input: t(
      "A %Path% for one local CSV or a sequence of %PipelineInput% objects with paths and descriptions. Supply %data_root%.",
      "Um objeto %Path% para um CSV local ou uma sequência de %PipelineInput% com caminho e descrição. Informe %data_root%.",
    ),
    processing: t(
      "%run_pipeline% delegates to %run_pipeline_many%. Bronze and Silver run for each input before Gold combines the pairs.",
      "%run_pipeline% delega para %run_pipeline_many%. Cada entrada passa por Bronze e Silver. Os pares selecionados seguem para o Gold.",
    ),
    output: t(
      "%PipelineResult% returns three paths. %BatchResult% contains source pairs and the Gold path and exposes %batch_id%.",
      "%PipelineResult% traz três caminhos. %BatchResult% contém os pares de origem e o caminho Gold e expõe %batch_id%.",
    ),
    source: "pipeline.py",
    hint: t("Direct call · Synchronous · Python objects", "Chamada direta · Síncrona · Objetos Python"),
  },
];

const scenarios = [
  {
    title: t("Accepted row", "Linha aceita"),
    bronze: t(
      "A valid origin ID on a flight with no cancellation or diversion.",
      "Uma linha com ID de origem válido. O voo não foi cancelado nem desviado.",
    ),
    silver: t(
      "The row passes validation and retains its source position.",
      "A linha passa pelas regras e mantém sua posição de origem.",
    ),
    gold: t(
      "Lineage marks this row as retained. It also appears in facts.",
      "A linhagem registra uma linha retida. Ela também entra nos fatos.",
    ),
    effect: t("One eligible departure and one delay.", "A série recebe 1 partida elegível e 1 atraso."),
    rate: t("1 of 1 · 100%", "1 de 1 · 100%"),
  },
  {
    title: t("Missing ID", "ID ausente"),
    bronze: t(
      "OriginAirportID is blank. The original copy preserves the value.",
      "O campo OriginAirportID está vazio. A cópia original preserva o valor.",
    ),
    silver: t(
      "The row goes to quarantine with the rejection reason.",
      "A linha entra na quarentena com o motivo da rejeição.",
    ),
    gold: t(
      "Consolidated quarantine preserves the rejection. The row stays outside facts and lineage.",
      "A quarentena consolidada preserva a rejeição. A linha fica fora dos fatos e da linhagem.",
    ),
    effect: t(
      "With no eligible rows, the rate is null. Quality reports one rejection.",
      "Sem outras linhas elegíveis, a taxa fica indefinida. A qualidade registra uma rejeição.",
    ),
    rate: t("0 of 0 · null", "0 de 0 · null"),
  },
  {
    title: t("Exact copy", "Cópia exata"),
    bronze: t(
      "The CSV contains two identical rows.",
      "O mesmo CSV contém duas linhas com todos os valores idênticos.",
    ),
    silver: t(
      "Both pass validation. Silver marks the second as an exact repeat.",
      "As duas passam pelas regras. A segunda recebe a marca de repetição exata.",
    ),
    gold: t(
      "Lineage preserves both copies. Only the first reaches facts.",
      "A linhagem preserva as duas. Só a primeira entra nos fatos.",
    ),
    effect: t(
      "The second copy adds nothing to the denominator. The report counts one exact exclusion.",
      "A segunda cópia não aumenta o denominador. O relatório conta uma exclusão exata.",
    ),
    rate: t("1 of 1 · 100%", "1 de 1 · 100%"),
  },
];

// [stage, lifetime, title, location, writer, purpose]. Stage 7 spans all layers.
const inventory = [
  [
    0,
    3,
    t("Original ZIP and CSV", "ZIP e CSV de origem"),
    t("User-selected folder", "Pasta escolhida pelo usuário"),
    t("User · extract_csv", "Usuário · extract_csv"),
    t(
      "Select the source and extract it independently of the catalog.",
      "A fonte é externa. O download e a extração são locais e independentes do catálogo.",
    ),
  ],
  [
    0,
    3,
    t("Airport lookup", "Referência de aeroportos"),
    t("--airport-lookup · BTS file", "--airport-lookup · arquivo BTS"),
    t("User · audit_months", "Usuário · audit_months"),
    t(
      "Auxiliary codes and descriptions. The audit checks IDs and records a hash of this reference.",
      "Arquivo auxiliar de códigos e descrições. A auditoria verifica os IDs e identifica a referência pelo hash.",
    ),
  ],
  [
    0,
    1,
    t("Temporary extraction", "Extração temporária"),
    t("destination/.extract-*/", "destino/.extract-*/"),
    "extract_csv",
    t(
      "The extractor checks size, publishes a plain filename and removes temporary files on exit.",
      "O extrator limita o tamanho e publica o CSV com nome simples. A pasta temporária é removida ao sair.",
    ),
  ],
  [
    1,
    1,
    t("Multipart upload", "Upload multipart"),
    t("System temporary directory / name.csv", "Temporários do sistema / nome.csv"),
    "FastAPI · _ingest",
    t(
      "The request can use memory and disk. The working copy is removed after upload.",
      "A requisição pode usar memória e disco. A cópia de trabalho é removida ao terminar o envio.",
    ),
  ],
  [
    1,
    0,
    t("Job queue", "Fila de processamento"),
    "data/catalog.sqlite3 · jobs",
    "Catalog.enqueue · worker",
    t(
      "HTTP request, state, stage, timestamps, error and resulting batch. CLI runs do not create jobs.",
      "Pedido HTTP, estado, camada, horários, erro e lote resultante. Os comandos da CLI não geram jobs.",
    ),
  ],
  [
    1,
    0,
    t("Job selection", "Seleção do pedido"),
    "data/catalog.sqlite3 · job_files",
    "Catalog.enqueue",
    t(
      "Links job_id to file_id and position, preserving order and repetitions.",
      "Liga job_id a file_id e posição. Mantém a ordem e as repetições.",
    ),
  ],
  [
    1,
    2,
    t("Worker and fixed selection", "Executor e seleção fixa"),
    t("Server process", "Processo do servidor"),
    "jobs.worker · create_app",
    t(
      "One thread processes the local queue. In read-only mode the server keeps its configured selection in memory.",
      "Uma thread executa a fila local. No modo de leitura, os lotes permitidos são configurados na inicialização e ficam em memória.",
    ),
  ],
  [
    2,
    0,
    t("Original content", "Conteúdo original"),
    "data/bronze/{sha256}.raw",
    "ingest_local",
    t(
      "A byte-for-byte copy of the CSV identified by its content.",
      "Cópia íntegra do CSV, identificada pelo conteúdo.",
    ),
  ],
  [
    2,
    0,
    t("Source metadata", "Metadados da fonte"),
    "data/bronze/{sha256}.json",
    "ingest_local",
    t(
      "Provenance, name, size, checksum and ingestion time.",
      "Procedência, nome, tamanho, hash e instante de ingestão.",
    ),
  ],
  [
    2,
    0,
    t("File registry", "Catálogo de arquivos"),
    "data/catalog.sqlite3 · files",
    "Catalog.register_file",
    t(
      "ID, first filename, size and ingestion time. CSV contents stay in Bronze.",
      "ID, primeiro nome, tamanho e instante de ingestão. O conteúdo do CSV fica na Bronze.",
    ),
  ],
  [
    2,
    1,
    t("Staging copy", "Cópia em preparação"),
    "data/bronze/.ingest-stage-{run_id}/",
    "staging_directory · copy_to_bronze",
    t(
      "Working area before publishing bytes and metadata.",
      "Área de trabalho anterior à publicação dos bytes e dos metadados.",
    ),
  ],
  [
    3,
    0,
    t("Accepted rows", "Registros aceitos"),
    "data/silver/{sha256}-v7/silver.parquet",
    "build_silver",
    t(
      "Normalized values, source hash, position and repeat flags.",
      "Dados normalizados com hash da origem, posição e sinalizadores de repetição.",
    ),
  ],
  [
    3,
    0,
    t("Source quarantine", "Quarentena da fonte"),
    "data/silver/{sha256}-v7/quarantine.parquet",
    "build_silver",
    t(
      "Rejected rows, raw content, position and reasons.",
      "Linhas rejeitadas, conteúdo original, posição e motivos.",
    ),
  ],
  [
    3,
    0,
    t("Silver manifest", "Manifesto Silver"),
    "data/silver/{sha256}-v7/manifest.json",
    "build_silver",
    t(
      "Version, source, UTC date, columns, counts and both Parquet hashes.",
      "Versão, origem, data UTC, colunas, contagens e hashes dos dois Parquets.",
    ),
  ],
  [
    3,
    2,
    t("Per-source indexes", "Índices por fonte"),
    t("Process memory", "Memória do processo"),
    "build_silver · BatchIndex",
    t(
      "Two sets track exact rows and candidate keys, including eligible quarantined rows. Both start empty for each source.",
      "Dois conjuntos acompanham linhas exatas e chaves candidatas, inclusive na quarentena quando a chave é válida. Cada fonte começa com conjuntos vazios.",
    ),
  ],
  [
    3,
    1,
    t("Optional SQLite indexes", "Índices SQLite opcionais"),
    "data/silver/.silver-stage-{run_id}/duplicates.sqlite3",
    "build_silver",
    t(
      "Before a block would exceed 700,000 rows or when RSS reaches 512 MiB, both sets move here. Removed before publication.",
      "Antes de um bloco ultrapassar 700.000 linhas acumuladas ou ao atingir 512 MiB de RSS, os dois conjuntos migram para cá. Removidos antes da publicação.",
    ),
  ],
  [
    4,
    0,
    t("Retained facts", "Fatos retidos"),
    "data/gold/{batch_id}-v2/facts.parquet",
    "prepare_gold",
    t(
      "Only accepted observations retained after exact deduplication.",
      "Somente registros aceitos e retidos após excluir cópias exatas.",
    ),
  ],
  [
    4,
    0,
    t("Complete lineage", "Linhagem completa"),
    "data/gold/{batch_id}-v2/lineage.parquet",
    "prepare_gold",
    t(
      "All accepted rows, including excluded copies linked to their retained observation.",
      "Todos os aceitos, inclusive cópias excluídas, com a referência para a linha retida.",
    ),
  ],
  [
    4,
    0,
    t("Consolidated quarantine", "Quarentena consolidada"),
    "data/gold/{batch_id}-v2/quarantine.parquet",
    "prepare_gold",
    t("Rejections in this selection, assessed separately.", "Rejeições da seleção, analisadas em separado."),
  ],
  [
    4,
    0,
    t("Batch identity", "Identidade do lote"),
    "data/gold/{batch_id}-v2/manifest.json",
    "prepare_gold",
    t(
      "Versions, sources, selected copies, counts and artifact hashes.",
      "Versões, fontes, cópias selecionadas, contagens e hashes dos artefatos.",
    ),
  ],
  [
    4,
    0,
    t("Batch registry", "Registro do lote"),
    "data/catalog.sqlite3 · batches",
    "Catalog.register_batch",
    t(
      "Gold ID and version. Batch registration, job completion and execution completion share a transaction.",
      "ID e versão Gold. O registro do lote e a conclusão da tarefa e da execução compartilham a mesma transação.",
    ),
  ],
  [
    4,
    1,
    t("Compact index", "Índice compacto"),
    "data/gold/.silver-stage-{run_id}/ · seen.sqlite3 · rows.bin",
    "prepare_gold · batch_index",
    t(
      "Gold skips both files when dates are disjoint and Silver flags no internal copies. Otherwise it indexes candidates by hash, compares complete rows and removes both files before publication.",
      "A Gold dispensa os dois arquivos quando as datas são disjuntas e a Silver não sinaliza cópias internas. Nos demais casos, localiza candidatos pelo hash, compara as linhas completas e remove os dois arquivos antes de publicar.",
    ),
  ],
  [
    5,
    2,
    t("SQL connection and view", "Conexão e visão SQL"),
    "DuckDB · numbered_lineage",
    "connect_lineage · GoldSession",
    t(
      "The session checks all candidate keys before filtering. Unique keys use position 1. Repeated keys keep the ordered window.",
      "A sessão verifica as chaves candidatas antes dos filtros. Se todas forem únicas, usa a posição 1. Se houver repetição, mantém a janela ordenada.",
    ),
  ],
  [
    5,
    2,
    t("Intermediate results", "Dados intermediários"),
    t("Process memory", "Memória do processo"),
    "summarize · rank_metrics",
    t(
      "Groups, filters, quantiles and ranks are computed per query.",
      "Agrupamentos, filtros, quantis e posições são calculados a cada consulta.",
    ),
  ],
  [
    6,
    2,
    t("Analytical response", "Resposta analítica"),
    t("HTTP · stdout · Python objects", "HTTP · stdout · objetos Python"),
    t("API · CLI · Gold functions", "API · CLI · funções Gold"),
    t(
      "The client decides whether to save a response. The server stores no query results.",
      "O servidor não arquiva cada consulta. O consumidor decide se vai salvar o JSON.",
    ),
  ],
  [
    6,
    3,
    t("Exported report", "Relatório salvo manualmente"),
    "data/bts-2026/audit-4da6268a5cd8.json",
    t("Local audit export", "Exportação local da auditoria"),
    t(
      "An example from the quarterly audit. The caller chooses the filename and directory.",
      "Exemplo salvo da validação real. O nome e a pasta dependem de quem exporta.",
    ),
  ],
  [
    1,
    0,
    t("Worker lock file", "Arquivo de trava do executor"),
    "data/.ingestion.lock",
    "exclusive_lock",
    t(
      "The file can remain on disk. The OS releases the lock when the process exits.",
      "O arquivo pode permanecer após o encerramento. A trava efetiva é liberada pelo sistema operacional.",
    ),
  ],
  ...[2, 3, 4].flatMap((i) => [
    [
      i,
      0,
      names[i] + t(" journal", " · diário"),
      "data/" + names[i].toLowerCase() + "/ingestion_runs.sqlite3 · runs",
      "run_recorded",
      t(
        "One run_id per recorded attempt, with status, timestamps, provenance, checksum, object and error type.",
        "Um run_id por tentativa registrada, com status, horários, procedência, checksum, objeto e tipo de erro.",
      ),
    ],
    [
      i,
      0,
      t("Layer lock file", "Trava da camada"),
      "data/" + names[i].toLowerCase() + "/.ingestion.lock",
      "exclusive_lock",
      t(
        "Only the lock file can remain. The lock lasts for one operation.",
        "O arquivo pode permanecer. A trava dura apenas durante a operação.",
      ),
    ],
  ]),
  ...[3, 4].map((i) => [
    i,
    1,
    t("Publication in progress", "Publicação em preparo"),
    "data/" + names[i].toLowerCase() + "/.silver-stage-{run_id}/",
    "staging_directory · publish_directory",
    t(
      "The verified directory receives its final name by atomic rename.",
      "Os Parquets e o manifesto verificados recebem o diretório definitivo por renomeação atômica.",
    ),
  ]),
  [
    7,
    0,
    t("Execution history", "Histórico de execuções"),
    "data/catalog.sqlite3 · executions",
    "Operations.track",
    t(
      "One execution_id per tracked run with kind, status, source count, timing and optional job_id or batch_id.",
      "Um execution_id por execução acompanhada com tipo, estado, fontes, duração e, quando houver, job_id ou batch_id.",
    ),
  ],
  [
    7,
    0,
    t("Attempts and progress", "Tentativas e progresso"),
    "data/catalog.sqlite3 · execution_stages",
    "stage · checkpoint",
    t(
      "Ordered stages, journal IDs, processed rows, quarantine, bytes, timing, reuse and error type.",
      "Ordem das etapas, IDs do diário, linhas, quarentena, bytes, tempos, reutilização e tipo de erro.",
    ),
  ],
  [
    7,
    0,
    t("Historical alerts", "Alertas históricos"),
    "data/catalog.sqlite3 · execution_alerts",
    "compare_stage",
    t(
      "High quarantine or slow processing detected against comparable stages. Other summary notices follow from counts and status.",
      "Quarentena elevada ou lentidão detectada por comparação. Os demais avisos vêm das contagens e do estado.",
    ),
  ],
  [
    7,
    0,
    t("Rotating events", "Eventos com rotação"),
    "data/logs/aeroflow.jsonl",
    "event · log_root",
    t(
      "One JSON object per event. Rotate at 5 MiB, keep three backups. AEROFLOW_LOG_DIR can redirect or disable file output.",
      "Um JSON por evento. Rotação em 5 MiB com três cópias. AEROFLOW_LOG_DIR permite redirecionar ou desativar a gravação.",
    ),
  ],
  [
    7,
    2,
    t("HTTP measurements", "Métricas HTTP"),
    "app.state.http_metrics",
    "RequestLog · HttpMetrics",
    t(
      "Requests, 4xx, 5xx, mean latency and p95 by method and route template. Restart clears these counters.",
      "Requisições, 4xx, 5xx, média e p95 por método e modelo de rota. Reiniciar a API zera os contadores.",
    ),
  ],
  [
    7,
    1,
    t("Active execution lock", "Trava da execução ativa"),
    "data/.aeroflow-{execution_id}.lock",
    "Operations.track",
    t(
      "Protects non-job runs from premature interruption recovery. The worker holds the root lock for jobs.",
      "Evita marcar execuções ativas como interrompidas. Nas tarefas da API, o worker detém a trava da raiz.",
    ),
  ],
  [
    7,
    0,
    t("Log writer lock", "Trava de escrita dos logs"),
    "data/logs/.aeroflow-log.lock",
    "file_lock",
    t(
      "Serializes local writes and rotation. The lock file can remain.",
      "Coordena gravação e rotação entre processos locais. O arquivo da trava pode permanecer.",
    ),
  ],
];
