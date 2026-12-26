"use strict";
const $ = (id) => document.getElementById(id);
const icons = {
  flow: "M3 4h6v6H3zM15 14h6v6h-6zM9 7h6a3 3 0 0 1 3 3v4M3 14h6v6H3zM6 10v4",
  folder: "M2 6a2 2 0 0 1 2-2h5l2 3h9a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2Z M2 10h20",
  code: "m7 6-6 6 6 6m10-12 6 6-6 6M14 3l-4 18",
  chart: "M3 3v18h18M8 16v-5m5 5V5m5 11V8",
  print: "M6 9V3h12v6M6 17H3V9h18v8h-3M6 14h12v7H6zM17 11h1",
  left: "m15 5-7 7 7 7",
  right: "m9 5 7 7-7 7",
  enter: "M14 4h6v16h-6M3 12h13m-5-5 5 5-5 5",
  exit: "M10 4H4v16h6M9 12h12m-5-5 5 5-5 5",
  proc: "M4 7h16M4 17h16M9 4v6m6 4v6",
  disk: "M3 14 6 4h12l3 10v5H3zM3 14h18M15 16.5h2",
  clock: "M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0M12 6v6l4 2",
  ram: "M5 5h14v14H5zM9 9h6v6H9zM9 2v3m6-3v3M9 19v3m6-3v3M2 9h3m-3 6h3m14-6h3m-3 6h3",
  user: "M4 21v-2a8 6 0 0 1 16 0v2M16 7a4 4 0 1 1-8 0 4 4 0 1 1 8 0",
  info: "M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0M12 11v5m0-9v.2",
  layers: "m2 7 10-5 10 5-10 5zM2 12l10 5 10-5M2 17l10 5 10-5",
};
const icon = (k) =>
  `<svg class="ico" aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round"><path d="${icons[k]}"/></svg>`;
document
  .querySelectorAll("[data-icon]")
  .forEach((el) => el.insertAdjacentHTML("afterbegin", icon(el.dataset.icon)));

// Independent SVGs keep the flow diagram sharp in the offline guide.
function illustration(i) {
  const palette = [
    ["#e3f2ff", "#86bff0", "#497eae"],
    ["#9df2e2", "#45c4b4", "#138b82"],
    ["#ffd2aa", "#e1955e", "#a95f34"],
    ["#edf3fa", "#a9bdcf", "#738ca5"],
    ["#fff0a0", "#f6c44b", "#cc871a"],
    ["#cebefc", "#9c84e7", "#684ec2"],
    ["#a4e9eb", "#47b6c6", "#14748a"],
  ][i];
  const [top, side, dark] = palette;
  const gradient = "url(#g" + i + ")";
  const slab = (
    y,
  ) => `<g transform="translate(0 ${y})" stroke="${dark}" stroke-linejoin="round" stroke-width="1.15">
 <path fill="${side}" d="M19 42 60 59 101 42v11L60 72 19 53Z"/>
 <path fill="${dark}" d="M60 61 101 42v11L60 72Z"/>
 <path fill="${gradient}" d="m19 42 41-19 41 19-41 19Z"/>
 <path d="m25 46 32 15" stroke="white" opacity=".7"/>
 <path d="m27 50 9 4" stroke="white" stroke-width="2.5"/></g>`;
  const sheet = `<path d="M38 12h32l13 13v51H38z" fill="#fff" stroke="#4886b3" stroke-width="2"/><path d="M70 12v14h13" fill="#cbe4f6" stroke="#4886b3" stroke-width="1.7"/><path d="M45 32h30v22H45zM45 39h30M45 46h30M55 32v22m10-22v22" fill="none" stroke="#6d9dc1" stroke-width="1.6"/>`;
  const drawings = [
    `<path d="M37 56H24a14 14 0 0 1-1-28A20 20 0 0 1 61 23a15 15 0 0 1 18 18c0 8-5 15-14 15" fill="${gradient}" stroke="#4b88b7" stroke-width="2"/><g transform="translate(11 12)">${sheet}<rect x="30" y="48" width="45" height="21" rx="4" fill="#296eb0"/><text x="52" y="63" font-size="14" font-family="Arial" font-weight="bold" text-anchor="middle" fill="white">CSV</text></g>`,
    `<path fill="${gradient}" stroke="${dark}" stroke-width="1.8" d="M18 57 35 31h50l17 26v24H18z"/><path fill="${dark}" d="M22 58h23l5 10h20l5-10h23L82 37H38z"/><path d="M18 57h25l6 10h22l6-10h25v23q0 4-5 4H23q-5 0-5-4z" fill="${gradient}" stroke="${dark}" stroke-width="2"/><path d="m41 31 19-19 19 19H67v22H53V31Z" fill="#168a81" stroke="white" stroke-width="2.5"/><circle cx="90" cy="72" r="3" fill="#fff"/>`,
    ...[2, 3, 4].map(
      (n) =>
        slab(19) +
        slab(3) +
        slab(-13) +
        `<g transform="translate(60 29) scale(1 .58) rotate(-40)" stroke="${dark}" fill="none" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round">` +
        (i === 2
          ? '<path d="M-13-12h26v24h-26zM-13-4h26m-26 8h26M-4-4v16m9-16v16"/>'
          : i === 3
            ? '<path d="M-14-13h28L4 0v11l-8 3V0Z"/>'
            : '<path d="M-14 1-5 10 14-10" stroke-width="5"/>') +
        "</g>",
    ),
    `<g stroke="${dark}" stroke-width="1.7">${[40, 24, 8].map((y) => `<path fill="${gradient}" d="M19 ${y + 15}a33 13 0 0 0 66 0v17a33 13 0 0 1-66 0Z"/>`).join("")}<ellipse cx="52" cy="23" rx="33" ry="13" fill="#e5defb"/></g><circle cx="80" cy="60" r="17" stroke="#41367d" stroke-width="5" fill="#fafaff" fill-opacity=".83"/><path stroke="#41367d" stroke-linecap="round" stroke-width="9" d="m93 74 12 13"/><path d="m72 62 6-6 5 5 6-7" stroke="#8067d1" stroke-width="3" fill="none"/>`,
    `<path d="M51 68h18v13l10 4H41l10-4z" fill="#94b3c5" stroke="#31516e" stroke-width="2"/><rect x="12" y="14" width="96" height="58" rx="6" fill="#fff" stroke="#31516e" stroke-width="3"/><path d="M12 25h96" stroke="#31516e" stroke-width="2"/><path d="M19 20h3m3 0h3m3 0h3" stroke="#31516e" stroke-width="2.5"/><path d="M24 48h11v15H24zm17-7h11v22H41zm17-9h11v31H58z" fill="${gradient}"/><circle cx="87" cy="47" r="10" fill="none" stroke="#7d9fbc" stroke-width="6"/><path fill="none" d="M87 37a10 10 0 0 1 9 15" stroke="#10a89a" stroke-width="6"/>`,
  ];
  return `<svg class="art" aria-hidden="true" viewBox="0 0 120 102"><defs><linearGradient id="g${i}" x1="0" y1="0" x2="1" y2=".7"><stop stop-color="${top}"/><stop offset="1" stop-color="${side}"/></linearGradient></defs><ellipse cx="60" cy="88" rx="38" ry="5" fill="#2d587a" opacity=".09"/>${drawings[i]}</svg>`;
}
function tabs(id, items, value, fn) {
  const host = $(id);
  host.innerHTML = items.map((s, i) => `<button aria-pressed="${i === value}">${s}</button>`).join("");
  [...host.children].forEach(
    (el, i) =>
      (el.onclick = () => {
        [...host.children].forEach((b) => b.setAttribute("aria-pressed", String(el === b)));
        fn(i);
      }),
  );
}

const format = (text) => text.replace(/%([^%]+)%/g, "<code>$1</code>");
const note = (text) => `<div class="bar flex">${icon("info")}<div>${format(text)}</div></div>`;
const badge = (i) =>
  `<span class="tag c${i}">${icon(["disk", "clock", "ram", "user"][i])}${lifetimes[i]}</span>`;
const stepName = t("Step", "Etapa");
const actions = [
  t("You prepare", "Você prepara"),
  t("You choose", "Você escolhe"),
  t("Automatic", "Automático"),
  t("Automatic", "Automático"),
  t("Automatic", "Automático"),
  t("On request", "Sob demanda"),
  t("Optional export", "Exportação opcional"),
];
const signals = [
  t(
    "Download the ZIP and extract its CSV. Tracking starts when AeroFlow processes the file.",
    "Baixe o ZIP e extraia o CSV. O acompanhamento começa quando o AeroFlow processa o arquivo.",
  ),
  null,
  t(
    "A new attempt gets a %run_id% in the layer journal. Reused artifacts retain their original provenance.",
    "Cada tentativa registrada recebe um %run_id% no diário da camada. A reutilização preserva a procedência original.",
  ),
  t(
    "Checkpoints distinguish new, reused and quarantined rows. A repeated selection can complete without processing new rows.",
    "Os registros de progresso separam linhas novas, reutilizadas e em quarentena. Uma seleção repetida pode ser concluída sem processar novas linhas.",
  ),
  t(
    "The final summary counts each source once. Reused stages are reported separately. Operational alerts do not discard rows.",
    "O resumo final conta cada fonte uma vez e indica as etapas reutilizadas. Avisos operacionais não descartam linhas.",
  ),
  t(
    "Each new query reads the selected batch. HTTP counters and latency live in the API process. No new job is required.",
    "Cada consulta lê o lote escolhido. Os contadores e a latência HTTP ficam na memória da API. Não é preciso criar outra tarefa.",
  ),
  t(
    "The catalog keeps processing history. Save analytical results explicitly to deliver a separate report.",
    "O catálogo guarda o histórico do processamento. Para entregar um relatório independente, salve o resultado da consulta.",
  ),
];
const tracking = [
  t(
    "The response header %X-Execution-ID% identifies this HTTP exchange. The worker has its own %execution_id% in the job body.",
    "O cabeçalho de resposta %X-Execution-ID% identifica esta requisição HTTP. O %execution_id% no corpo da tarefa pertence ao worker.",
  ),
  t(
    "An interactive terminal shows progress and the final summary on %stderr%. The JSON on %stdout% stays ready for scripts.",
    "O terminal interativo exibe o progresso e o resumo final em %stderr%. O JSON em %stdout% continua disponível para scripts.",
  ),
  t(
    "The high-level pipeline records execution history and rotating events under %data_root%. The returned object points to the published files.",
    "O pipeline de alto nível registra o histórico e os eventos com rotação em %data_root%. O objeto retornado aponta para os arquivos publicados.",
  ),
];
const delivery = [
  t(
    "The client receives JSON. Use %batch_id% for all pages, then combine %items% before exporting.",
    "O cliente recebe JSON. Use o mesmo %batch_id% em todas as páginas e reúna os %items% antes de exportar.",
  ),
  t(
    "Use %report% and %audit% with the returned Gold path. Capture the JSON from %stdout% in PowerShell.",
    "Use %report% e %audit% com o caminho Gold retornado. Capture o JSON de %stdout% pelo PowerShell.",
  ),
  t(
    "Collect typed summaries and quality counts from %GoldSession%. Save dates in ISO format when writing JSON.",
    "Reúna os resumos tipados e as contagens de qualidade da %GoldSession%. Salve as datas no formato ISO ao gravar JSON.",
  ),
];

function step(i, m) {
  if (i === 1)
    return {
      ...stages[i],
      ...modesText[m],
      note: t(
        "Only the writable API queues jobs. CLI and Python call the pipeline directly.",
        "Só a API com escrita usa a fila. A CLI e o Python chamam o pipeline diretamente.",
      ),
    };
  if (i === 6) return { ...stages[i], output: delivery[m] };
  return stages[i];
}

function actionButton(i) {
  if (i === 0 || i === 3)
    return `<details><summary>${t("Show the 19 CSV columns", "Ver as 19 colunas do CSV")}</summary>
      <p>${columns.map((x) => `<code>${x}</code>`).join(" ")}</p>
      <p>${t("All columns must exist. Optional fields can be empty.", "O cabeçalho exige todas as colunas. Campos opcionais podem ficar vazios.")}</p>
      <a href="https://www.transtats.bts.gov/Fields.asp?gnoyr_VQ=FGJ" target="_blank" rel="noopener noreferrer">${t("BTS field dictionary", "Dicionário do BTS")} ↗</a></details>`;
  if (i === 4)
    return note(
      t(
        "Input = accepted + quarantined.<br>Accepted = retained + excluded exact copies.",
        "Entrada = aceitas + quarentena.<br>Aceitas = retidas + cópias exatas excluídas.",
      ),
    );
  return "";
}

function inspect(i, m) {
  const s = step(i, m);
  const files = inventory.filter(([stage, , , path]) =>
    i === 1 && m !== 0
      ? path.endsWith("· files") || path.endsWith("· batches")
      : stage === i && !path.endsWith(".lock") && !path.endsWith("*/"),
  );
  const labels = [t("Input", "Entrada"), t("Processing", "Processamento"), t("Output", "Saída")];
  const rows = [s.input, s.processing, s.output].map(
    (text, n) =>
      `<div class="row"><span class="iconbox">${icon(["enter", "proc", "exit"][n])}</span><div><h3>${labels[n]}</h3><p>${format(text)}</p></div></div>`,
  );
  $("signal").innerHTML =
    `<div class="description"><strong>${actions[i]} · ${modes[m]}</strong><p>${format(signals[i] || tracking[m])}</p></div>
    <button class="btn" data-page="interfaces">${t("Run the example", "Ver exemplo executável")} ${icon("code")}</button>
    <button class="btn" data-storage="7">${monitoring} ${icon("right")}</button>`;
  $("inspect").innerHTML =
    `<div class="cols"><article class="panel padded"><div class="eyebrow">${stepName} 0${i + 1} / 07</div>
    <h2>${s.title}</h2><p class="lead">${s.intro}</p>${rows.join("")}
    ${actionButton(i)}
    <details><summary>${t("Where is this implemented?", "Onde isso acontece no código?")}</summary>
    <p><code>src/aeroflow/</code></p><p>${s.source
      .split(" · ")
      .map((x) => `<code>${x}</code>`)
      .join(" ")}</p></details></article>
    <div class="panel padded"><div class="flex spread"><h2 class="section-title">${icon("folder")}${t("Storage", "Onde fica")}</h2>
    <button class="btn" data-storage="${i}">${t("Inventory", "Ver inventário")} ${icon("right")}</button></div>
    ${files.map(([, l, title, path, , desc]) => `<div class="record"><div class="flex spread"><b>${title}</b>${badge(l)}</div><code>${path}</code><p>${desc}</p></div>`).join("")}</div></div>
    ${note(s.note)}`;
}
let active = 0,
  mode = 0;
function renderMap(scroll = true) {
  const subtitles = [
    "ZIP / CSV",
    modes[mode],
    t("Original bytes", "Cópia original"),
    t("Validation", "Validação"),
    t("Consolidation", "Consolidação"),
    t("SQL query", "Consulta SQL"),
    [
      t("JSON response", "Resposta JSON"),
      t("JSON on stdout", "JSON no terminal"),
      t("Python objects", "Objetos Python"),
    ][mode],
  ];
  if (!$("nodes").children.length) {
    $("nodes").innerHTML = names
      .map(
        (label, i) =>
          `<button class="node" data-step="${i}"><span class="index">0${i + 1}</span>${illustration(i)}${i === 6 ? "" : '<span class="link"></span>'}<b>${label}</b><small></small></button>`,
      )
      .join("");
  }
  [...$("nodes").children].forEach((b, i) => {
    b.setAttribute("aria-pressed", String(i === active));
    b.querySelector("small").textContent = subtitles[i];
  });
  $("hint").innerHTML = icon("flow") + "<strong>" + modesText[mode].hint + "</strong>";
  $("prev").disabled = active === 0;
  $("next").disabled = active === 6;
  $("pos").textContent = stepName + " " + (active + 1) + " / 7";
  inspect(active, mode);
  if (scroll) centerStep();
}
function centerStep() {
  const box = $("route"),
    el = $("nodes").children[active];
  if (el && box.clientWidth)
    box.scrollLeft +=
      el.getBoundingClientRect().left -
      box.getBoundingClientRect().left +
      (el.clientWidth - box.clientWidth) / 2;
}

function showScenario(i) {
  const s = scenarios[i];
  $("trace").innerHTML = ["Bronze", "Silver", "Gold", t("Departure delay", "Atraso na partida")]
    .map(
      (title, k) =>
        '<div class="call"><b>' +
        title +
        "</b><p>" +
        [s.bronze, s.silver, s.gold, s.effect][k] +
        "</p>" +
        (k === 3 ? "<code>" + s.rate + "</code>" : "") +
        "</div>",
    )
    .join("");
}
tabs(
  "cases",
  scenarios.map((s) => s.title),
  0,
  showScenario,
);
showScenario(0);
$("prev").onclick = () => {
  active--;
  renderMap();
};
$("next").onclick = () => {
  active++;
  renderMap();
};
$("nodes").onkeydown = (e) => {
  if (["ArrowLeft", "ArrowRight"].includes(e.key)) {
    e.preventDefault();
    active = Math.max(0, Math.min(6, Number(e.target.dataset.step) + (e.key === "ArrowLeft" ? -1 : 1)));
    renderMap();
    $("nodes").children[active].focus({ preventScroll: true });
  }
};
window.addEventListener("resize", centerStep);

const options = (items, label) =>
  [label, ...items].map((s, i) => `<option value="${i - 1}">${s}</option>`).join("");
$("life").innerHTML = options(lifetimes, t("All lifetimes", "Todas as durações"));
$("layer").innerHTML = options([...names, monitoring], t("All stages", "Todas as etapas"));
const clean = (s) =>
  s
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase();
function filter() {
  const term = clean($("search").value.trim()),
    life = +$("life").value,
    layer = +$("layer").value;
  const rows = inventory
    .filter(
      (f) =>
        (life < 0 || f[1] === life) &&
        (layer < 0 || f[0] === layer) &&
        clean([names[f[0]] || monitoring, lifetimes[f[1]], ...f.slice(2)].join(" ")).includes(term),
    )
    .sort((a, b) => a[0] - b[0]);
  $("count").innerHTML =
    rows.length +
    t(" of ", " de ") +
    inventory.length +
    t(" items", " itens") +
    ' · <button style="color:var(--teal);font-weight:600" id="clear">' +
    t("Clear filters", "Limpar filtros") +
    "</button>";
  $("clear").onclick = () => reset(-1);
  $("inventory").innerHTML =
    rows
      .map(
        ([i, l, title, path, fn, desc]) =>
          `<tr><td>${i === 7 ? monitoring : `<button data-step="${i}">${names[i]} ↗</button>`}</td><td><b>${title}</b><p><code>${path}</code></p></td><td>${badge(l)}</td><td><strong>${fn}</strong><p>${desc}</p></td></tr>`,
      )
      .join("") ||
    '<tr><td colspan="4">' +
      t(
        "No items found. Remove a filter or try another term.",
        "Nenhum item encontrado. Remova um filtro ou procure outro termo.",
      ) +
      "</td></tr>";
}
function reset(i) {
  $("layer").value = i;
  $("life").value = -1;
  $("search").value = "";
  filter();
}
for (const field of ["search", "layer", "life"]) $(field).oninput = filter;

const trackingGuide = [
  [
    t("Trace a row", "Rastrear uma linha"),
    t(
      "Start with %batch_id% and the Gold manifest. In lineage, %source_sha256% points to Bronze and %source_row% counts logical records from 1 after the header. Look up rejected rows in quarantine.",
      "Parta de %batch_id% e do manifesto Gold. Na linhagem, %source_sha256% aponta para Bronze e %source_row% conta registros lógicos a partir de 1 após o cabeçalho. Consulte as rejeições na quarentena.",
    ),
  ],
  [
    t("Trace a run", "Rastrear uma execução"),
    t(
      "The upload registers %file_id%. Only HTTP processing creates %job_id%. Match the worker’s %execution_id% to the ordered stages and each %run_id% to the layer journal. The polling request has a separate %X-Execution-ID%.",
      "O envio registra %file_id%. Só o processamento via HTTP cria %job_id%. Use o %execution_id% do worker para consultar as etapas em ordem e cada %run_id% para localizar a tentativa no diário da camada. A consulta de status tem seu próprio %X-Execution-ID%.",
    ),
  ],
  [
    t("Progress and outcome", "Progresso e resultado"),
    t(
      "Jobs expose %progress% once tracked. Intermediate writes occur at most once per second per stage. The terminal %summary% includes duration, counts, reused stages and alerts. Old jobs can have null tracking fields. HTTP p95 uses the latest 1,024 requests per method and route template.",
      "O campo %progress% aparece ao iniciar o acompanhamento. Atualizações intermediárias ocorrem no máximo uma vez por segundo por etapa. O %summary% final inclui duração, contagens, etapas reutilizadas e alertas. Tarefas antigas podem ter campos nulos. O p95 HTTP usa as últimas 1.024 requisições por método e modelo de rota.",
    ),
  ],
  [
    t("Read the alerts", "Interpretar alertas"),
    t(
      "%quarantine% signals rejected rows. For fresh Silver or Gold work, %high_quarantine% and %slow_processing% use 5–20 comparable prior stages. These warnings never discard rows. A %log.unavailable% warning allows processing to continue.",
      "%quarantine% sinaliza rejeições. Para trabalho novo em Silver ou Gold, %high_quarantine% e %slow_processing% usam de 5 a 20 etapas anteriores comparáveis. Os avisos não excluem linhas. Se aparecer %log.unavailable%, o processamento continua.",
    ),
  ],
  [
    t("After a restart", "Após reiniciar"),
    t(
      "Published files, SQLite records and log files persist. The worker marks abandoned jobs %interrupted% and resumes pending ones. After %failed% or %interrupted%, inspect %current_stage% and %error%, correct the cause and resubmit. Recorded temporary stages are cleaned on retry.",
      "Arquivos publicados, registros SQLite e logs persistem. O worker marca tarefas abandonadas como %interrupted% e retoma as pendentes. Após %failed% ou %interrupted%, verifique %current_stage% e %error%, corrija a causa e reenvie. As áreas temporárias registradas são limpas na próxima tentativa.",
    ),
  ],
  [
    t("Log retention", "Retenção de logs"),
    t(
      "Writable runs default to %logs/aeroflow.jsonl%. Set %AEROFLOW_LOG_DIR% to another directory or %off%. Removing the variable restores defaults. %AEROFLOW_LOG_LEVEL=INFO% enables JSON diagnostics on stderr. Catalog history survives file rotation.",
      "Execuções com escrita usam %logs/aeroflow.jsonl%. Defina %AEROFLOW_LOG_DIR% com outra pasta ou %off%. Remova a variável para restaurar o padrão. %AEROFLOW_LOG_LEVEL=INFO% ativa diagnósticos JSON em stderr. A rotação dos arquivos preserva o catálogo.",
    ),
  ],
];
$("roots").innerHTML =
  note(rootInfo) +
  `<div class="cols gap">${trackingGuide.map(([h, p]) => `<article class="panel padded"><h2>${h}</h2><p class="lead">${format(p)}</p></article>`).join("")}</div>`;

const tips = [
  t(
    "Use two PowerShell 7 terminals. Start a writable server in the first. Clear AEROFLOW_BATCH first because only one mode is allowed. In the second, the client sends the CSV, waits for completion and collects every page. The API exposes the job summary separately from analytical results.",
    "Use dois terminais PowerShell 7. Inicie o servidor com escrita no primeiro. Limpe AEROFLOW_BATCH antes, pois só um modo é permitido. No segundo, o cliente envia o CSV, aguarda a conclusão e reúne todas as páginas. A API expõe o resumo do processamento separado dos indicadores.",
  ),
  t(
    "Run in PowerShell 7. The CLI calls Python directly. In a terminal progress and summaries use stderr. The JSON on stdout remains available for scripts. Exit codes are 0 for success, 1 for failure and 2 for invalid arguments.",
    "Execute no PowerShell 7. A CLI chama Python diretamente. No terminal, progresso e resumo usam stderr. O JSON em stdout continua disponível para scripts. Os códigos de saída são 0 para sucesso, 1 para falha e 2 para argumentos inválidos.",
  ),
  t(
    "Save the example as example.py and run uv run --locked python example.py. Keep batch files unchanged while GoldSession is open. The context manager closes DuckDB on exit. Use separate sessions for concurrent threads.",
    "Salve o exemplo como example.py e execute uv run --locked python example.py. Mantenha os arquivos estáveis durante a GoldSession. O bloco with fecha a conexão DuckDB ao terminar. Use sessões distintas em threads concorrentes.",
  ),
];
const examples = [apiExample, cliExample, pythonExample];
function codeSample(value) {
  return `<pre>${value.replaceAll("&", "&amp;").replaceAll("<", "&lt;")}</pre>`;
}
function tutorial(m) {
  const instructions = t(
    "From the project root run %uv sync --locked% once. Place a valid BTS CSV at %flights.csv%. Each example saves monthly indicators and quality in a new file. Choose another filename if it exists.",
    "Na raiz do projeto, execute %uv sync --locked% uma vez. Coloque um CSV válido do BTS em %flights.csv%. Cada exemplo salva indicadores mensais e qualidade em um novo arquivo. Escolha outro nome se já existir.",
  );
  const setup =
    m === 0
      ? `<h3 class="gap">${t("Server", "Servidor")}</h3>${codeSample(serverExample)}<h3>${t("Client", "Cliente")}</h3>`
      : "";
  const extra =
    m === 0
      ? t(
          "Paths use %/api/v1%. Open %http://127.0.0.1:8000/docs% for Swagger. With multiple batches always supply %batch_id%. Pages hold up to 100 groups. Check 403 for blocked cross-origin writes, 409 for a busy upload or missing selection, 413 for size, 422 for input and 503 for unavailable data.",
          "As rotas usam %/api/v1%. Abra %http://127.0.0.1:8000/docs% para acessar o Swagger. Se houver vários lotes, informe %batch_id%. O limite é 100 grupos por página. Verifique 403 para escrita de outra origem, 409 para envio ocupado ou seleção ausente, 413 para tamanho, 422 para entrada e 503 para dados indisponíveis.",
        )
      : t(
          "The extended monthly audit also requires the airport reference and the list of expected months. This is a separate check from the standard quality report.",
          "A auditoria mensal ampliada também exige a referência de aeroportos e a lista de meses esperados. É uma conferência separada do relatório de qualidade padrão.",
        );
  return `<h2>${t("From input to export", "Da entrada à exportação")}</h2><p class="lead">${format(instructions)}</p><p class="lead">${tips[m]}</p>
    ${setup}${codeSample(examples[m])}<p>${format(extra)}</p>`;
}
function opList(list) {
  return (
    '<div class="list">' +
    list
      .map(
        ([verb, name, p]) =>
          `<div class="call">${verb ? '<span class="method ' + (verb === "POST" ? "post" : "") + '">' + verb + "</span>" : ""}<b>${name}</b><p>${p}</p></div>`,
      )
      .join("") +
    "</div>"
  );
}

function reference(m) {
  const list = m === 1 ? commands : functions;
  if (m !== 0)
    return `<h2>${m === 1 ? t("CLI commands", "Comandos da CLI") : t("Python functions", "Funções Python")}</h2>${opList(list)}`;
  return `<h2>${t("Writable mode", "Modo com escrita")} · ${writable.length}</h2>
    <p class="lead">${t("Requires AEROFLOW_DATA_ROOT", "Exige AEROFLOW_DATA_ROOT")}</p>${opList(writable)}
    <h2 class="gap">${t("Both modes", "Ambos os modos")} · ${shared.length}</h2>${opList(shared)}`;
}
function operations(m) {
  $("operations").innerHTML =
    `<div class="cols"><article class="panel padded">${tutorial(m)}</article><div class="panel padded">${reference(m)}</div></div>` +
    note(rootInfo);
}
function selectMode(m, fromMap) {
  mode = m;
  if (fromMap) active = 1;
  for (const id of ["modes", "protocols"])
    [...$(id).children].forEach((b, i) => b.setAttribute("aria-pressed", String(m === i)));
  operations(m);
  renderMap();
}
tabs("modes", modes, mode, (m) => selectMode(m, true));
tabs("protocols", modes, mode, (m) => selectMode(m, false));
operations(mode);

// Snapshot of the local quarterly audit. Rates are recomputed from the selected counts.
const batchId = "4da6268a5cd89918a1a7b0f6e5a5617902a6a5e2c3f419fdf964f1acc74a7991";
const periods = [
  [t("Quarter", "Trimestre"), 1810625, 32707, 8082, 469335, 1777918, 461930, 1769836],
  [t("July", "Julho"), 631970, 16530, 3402, 180564, 615440, 173461, 612038],
  [t("August", "Agosto"), 608389, 11313, 2869, 159617, 597076, 159636, 594207],
  [t("September", "Setembro"), 570266, 4864, 1811, 129154, 565402, 128833, 563591],
];

const rates = [
  [
    t("Departure delay", "Atraso na partida"),
    4,
    5,
    t(
      "Exclude cancellations and departures with no measured delay. Include diversions with a measured departure.",
      "Exclua cancelamentos e partidas sem atraso medido. Inclua desvios com partida medida.",
    ),
  ],
  [
    t("Arrival delay", "Atraso na chegada"),
    6,
    7,
    t(
      "Exclude cancellations, diversions and arrivals with no measured delay.",
      "Exclua cancelamentos, desvios e chegadas sem atraso medido.",
    ),
  ],
  [t("Cancellation", "Cancelamento"), 2, 1, t("All retained observations.", "Todas as observações retidas.")],
  [t("Diversion", "Desvio"), 3, 1, t("All retained observations.", "Todas as observações retidas.")],
];
const locale = document.documentElement.lang;
const number = (x) => x.toLocaleString(locale);
const pct = (x) =>
  x.toLocaleString(locale, { style: "percent", minimumFractionDigits: 2, maximumFractionDigits: 2 });
const headers = [
  t("Period", "Período"),
  t("Retained", "Retidos"),
  t("Cancelled", "Cancelados"),
  t("Diverted", "Desviados"),
  t("Late departures", "Partidas atrasadas"),
  t("Late arrivals", "Chegadas atrasadas"),
];
const summaryTable = `<div class="tablewrap gap"><table class="numbers tabular">
<thead><tr>${headers.map((x) => `<th>${x}</th>`).join("")}</tr></thead>
<tbody>${[1, 2, 3, 0].map((i) => `<tr><td><b>${periods[i][0]}</b></td>${[1, 2, 3, 4, 6].map((j) => `<td>${number(periods[i][j])}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
const findings = t(
  "All 1,810,625 input records passed Silver. Gold excluded no exact copies. No rows went to quarantine. The 1,935 cancelled flights with recorded departure delays stay out of both delay rates.",
  "Os 1.810.625 registros de entrada passaram pela Silver. A Gold não excluiu cópias exatas. Nenhuma linha foi para a quarentena. Os 1.935 cancelamentos com atraso de partida preenchido ficam fora das duas taxas de atraso.",
);
const interpretation = t(
  "Delays start at 15 minutes. JSON rates are fractions, or null for a zero denominator. A grouped query with no matches has no rows. An empty overall summary has one row with zero counts.",
  "O atraso começa em 15 minutos. No JSON, as taxas são frações ou null para um denominador zero. Uma consulta agrupada sem resultados não tem linhas. O resumo geral vazio traz uma linha com contagens zeradas.",
);
const reading = t(
  "Median, p90, p95 and p99 are calculated separately for all eligible values (including early flights) and delays of at least 15 minutes. Rankings preserve ties (1, 1, 3). The minimum denominator filters small groups. Undefined rates come last without a rank.",
  "Mediana, p90, p95 e p99 são calculados separadamente para todos os valores elegíveis (inclusive antecipações) e para atrasos a partir de 15 minutos. O ranking preserva empates (1, 1, 3). O denominador mínimo filtra grupos pequenos. Taxas indefinidas ficam no fim sem posição.",
);
const audit = t(
  "The three CSVs totaled about 820 MB. The local audit and HTTP processing agreed on the batch ID, quality and monthly and overall rates. In the documented HTTP run, processing after upload took 22 min 30 s and the temporary Gold index exceeded 2.6 GB. Resource usage varies by machine.",
  "Os três CSVs somaram cerca de 820 MB. A auditoria local e o processamento HTTP concordaram no ID do lote, na qualidade e nas taxas mensais e gerais. Na execução HTTP documentada, o processamento após os envios levou 22 min 30 s e o índice temporário Gold passou de 2,6 GB. O uso de recursos varia por máquina.",
);
const kpis = [
  [periods[0][1], t("Retained records", "Registros retidos")],
  [12, t("Reporting airlines", "Companhias")],
  [354, t("Origin airports", "Aeroportos de origem")],
  [6263, t("Directed routes", "Rotas direcionais")],
];
$("real").innerHTML = `
<div class="stats">${kpis.map(([value, label]) => `<div><strong>${number(value)}</strong><span>${label}</span></div>`).join("")}</div>
<div class="cols">
<article class="panel padded"><h2>${t("Calculate a rate", "Como calcular uma taxa")}</h2>
<div class="gap tabs" id="period" role="group" aria-label="${headers[0]}"></div>
<select class="gap" aria-label="${t("Measure", "Indicador")}" id="measure">${rates.map(([label], i) => `<option value="${i}">${label}</option>`).join("")}</select>
<div id="formula" aria-live="polite"></div></article>
<div class="panel padded"><h2>${t("Compare months", "Compare os meses")}</h2><div id="bars" class="gap"></div><p>${t("Scale from 0 to 100%. The quarterly rate uses the combined counts.", "Escala de 0 a 100%. A taxa do trimestre usa as contagens somadas.")}</p></div>
</div>
<div class="panel padded gap"><div class="flex spread"><h2>${t("Reconcile the batch", "Reconciliação do lote")}</h2><button class="btn" id="download">${t("Save quarterly counts (CSV)", "Salvar contagens do trimestre (CSV)")}</button></div>${summaryTable}<p class="lead">${findings}</p></div>
<div class="cols gap"><article class="panel padded"><h2>${t("Interpret results", "Interpretação")}</h2>
<p class="lead">${interpretation}</p><p class="lead">${reading}</p></article>
<article class="panel padded"><h2>${t("Audit evidence", "Origem dos números")}</h2><p class="lead">${audit}</p>
<div class="record"><b>batch_id</b><br><code>${batchId}</code></div>
<a href="../${locale}/multi-month-validation.md">${t("Reproduce the audit", "Reproduzir a auditoria")}</a></article></div>`;
$("download").onclick = () => {
  const lines = [
    "period,records,cancelled,diverted,departure_delayed,departure_denominator,arrival_delayed,arrival_denominator",
  ];
  periods.forEach((row, i) =>
    lines.push([["2026-Q3", "2026-07", "2026-08", "2026-09"][i], ...row.slice(1)].join(",")),
  );
  const link = document.createElement("a");
  link.download = "aeroflow-2026-Q3.csv";
  link.href = URL.createObjectURL(new Blob([lines.join("\r\n")], { type: "text/csv;charset=utf-8" }));
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
};
let period = 0;
function calc(i) {
  period = i;
  const [label, n, d, rule] = rates[+$("measure").value],
    row = periods[i];
  $("formula").innerHTML =
    `<div class="big metric">${pct(row[n] / row[d])}</div><div class="mono">${number(row[n])} ÷ ${number(row[d])}</div><p class="lead">${label} · ${rule}</p>`;
  $("bars").innerHTML = periods
    .slice(1)
    .map(
      (r) =>
        `<div class="flex spread"><strong>${r[0]}</strong><span class="mono">${pct(r[n] / r[d])}</span></div><div class="track"><i style="width:${(100 * r[n]) / r[d]}%;background:${i === 0 || r === row ? "#00786f" : "#87b9bc"}"></i></div>`,
    )
    .join("");
}
tabs(
  "period",
  periods.map((x) => x[0]),
  0,
  calc,
);
$("measure").onchange = () => calc(period);
calc(0);

function page() {
  const hash = location.hash.slice(1);
  const target = ["flow", "storage", "interfaces", "example"].includes(hash) ? hash : "flow";
  document.querySelectorAll("main>section").forEach((el) => (el.hidden = el.id !== target));
  document.querySelectorAll("nav a").forEach((a) => {
    if (a.hash === "#" + target) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  });
  document.querySelector(".language").hash = target;
  if (target === "flow") renderMap();
  if (target === "storage") filter();
  window.scrollTo(0, 0);
}
document.addEventListener("click", (e) => {
  const button = e.target.closest("button");
  if (!button) return;
  const d = button.dataset;
  if ("step" in d) {
    active = Number(d.step);
    if ($("flow").hidden) location.hash = "flow";
    else renderMap();
  }
  if ("storage" in d) {
    if (+d.storage === 1 && mode !== 0) {
      reset(-1);
      $("search").value = "catalog.sqlite3";
      filter();
    } else reset(+d.storage);
    location.hash = "storage";
  }
  if (d.page) location.hash = d.page;
});
window.addEventListener("hashchange", page);
page();
$("print").onclick = () => window.print();
window.addEventListener("beforeprint", () => {
  const list = (items) =>
    items.map(([title, body]) => `<article><h3>${title}</h3><p>${format(body)}</p></article>`).join("");
  $("sheet").innerHTML = `<h1>${document.title}</h1>
    ${list(stages.map((s, i) => [s.title, i === 1 ? modesText.map((x) => x.processing).join(" ") : [s.input, s.processing, s.output].join(" ")]))}
    <h2>${monitoring}</h2>${list(trackingGuide)}
    <h2>${t("Local inventory", "Inventário local")}</h2>${list(inventory.map(([i, l, title, path, writer, desc]) => [title, path + " · " + lifetimes[l] + " · " + writer + " · " + desc]))}
    ${modes.map((name, m) => `<h2>${name}</h2>${tutorial(m)}${reference(m)}`).join("")}
    <article>${$("annual").innerHTML}</article>
    <h2>${t("July–September 2026", "Julho a setembro de 2026")}</h2>${summaryTable}
    <p>${findings}</p><p>${interpretation}</p><p>${reading}</p><p>${audit}</p><code>${batchId}</code>`;
});
