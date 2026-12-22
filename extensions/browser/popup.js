/* Popup: read the active tab's notebook cells, analyze them locally, list suggestions by cell. */
"use strict";

const ext = globalThis.browser ?? globalThis.chrome;
const $ = (id) => document.getElementById(id);
const SEVERITY_ORDER = { error: 0, warning: 1, info: 2 };
const COMPLEXITY_KEY = "sparkcheck.complexity";

let tabId = null;

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (k === "class") node.className = v;
    else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v);
  }
  for (const c of children) if (c != null) node.append(c); // strings become text nodes: never HTML
  return node;
}

function setStatus(text, isError = false) {
  const s = $("status");
  s.hidden = !text;
  s.textContent = text || "";
  s.classList.toggle("error", isError);
}

async function inPage(func, args = []) {
  const [res] = await ext.scripting.executeScript({ target: { tabId }, world: "MAIN", func, args });
  return res && res.result;
}

async function readCells() {
  await ext.scripting.executeScript({ target: { tabId }, world: "MAIN", files: ["page/notebook.js"] });
  return inPage(() => window.__sparkcheckPage.cells());
}

function codeBlock(finding) {
  const text = finding.diff || finding.code;
  if (!text) return null;
  const pre = el("pre");
  if (finding.diff) {
    for (const line of text.split("\n")) {
      pre.append(el("span", { class: line.startsWith("+") ? "add" : line.startsWith("-") ? "del" : "ctx" }, line));
    }
  } else {
    pre.textContent = text;
  }
  const suggested = finding.diff
    ? text.split("\n").filter((l) => l.startsWith("+")).map((l) => l.slice(1)).join("\n")
    : text;
  const copy = el("button", { class: "copy", title: "Copy the suggested code" }, "Copy");
  copy.addEventListener("click", async () => {
    await navigator.clipboard.writeText(suggested);
    copy.textContent = "Copied";
    setTimeout(() => (copy.textContent = "Copy"), 1200);
  });
  return el("div", { class: "code-wrap" }, pre, copy);
}

function copyButton(label, text, props = {}) {
  const button = el("button", { type: "button", ...props }, label);
  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(text);
      button.textContent = "Copied";
    } catch (e) {
      button.textContent = "Couldn't copy";
    }
    setTimeout(() => (button.textContent = label), 1500);
  });
  return button;
}

/* The extension can't run Spark: it copies a cell that measures both versions in the user's own session. */
function measureBlock(finding, install) {
  if (!finding.measure) {
    return finding.measure_reason
      ? el("p", { class: "no-measure" }, "Can't be measured: ", finding.measure_reason) : null;
  }
  const todo = finding.measure_todo;
  const steps = el("div", { class: "steps" },
    el("p", {}, "Cell copied. Paste it into a new cell",
      todo ? `, replace the ${todo === 1 ? "part" : `${todo} parts`} marked FILL IN, and run it. ` : " and run it. ",
      "The result appears below it. Both versions run several times on your data, on a 10% sample when possible."),
    el("p", {}, "First time in this notebook? Run this in its own cell before it:"),
    el("div", { class: "code-wrap" }, el("pre", {}, install), copyButton("Copy", install, { class: "copy" })));
  steps.hidden = true;
  const button = copyButton("Measure on my data", finding.measure, { class: "measure" });
  button.addEventListener("click", () => (steps.hidden = false));
  return el("div", { class: "measure-wrap" }, button,
    todo ? el("span", { class: "todo" }, todo === 1 ? "1 part to fill in" : `${todo} parts to fill in`) : null, steps);
}

function lineLink(cell, line) {
  const link = el("button", { class: "where", title: "Show this line in the notebook" }, `line ${line}`);
  link.addEventListener("click", (e) => {
    e.preventDefault(); // don't toggle the <details>
    inPage((i, l) => window.__sparkcheckPage.reveal(i, l), [cell, line]);
  });
  return link;
}

function render(result, page) {
  const results = $("results");
  results.replaceChildren();
  const findings = result.findings.filter((f) => f.cell != null);
  const summary = $("summary");

  if (!findings.length) {
    summary.hidden = true;
    results.append(el("p", { class: "empty" },
      `No suggestions for ${page.cells.length} cell${page.cells.length === 1 ? "" : "s"}. Nice!`));
    return;
  }
  const cells = new Map();
  for (const f of findings) {
    if (!cells.has(f.cell)) cells.set(f.cell, []);
    cells.get(f.cell).push(f);
  }
  summary.hidden = false;
  summary.textContent = `${findings.length} suggestion${findings.length === 1 ? "" : "s"} in ` +
    `${cells.size} of ${page.cells.length} cells`;

  for (const [cell, items] of [...cells].sort((a, b) => a[0] - b[0])) {
    items.sort((a, b) => a.line - b.line || SEVERITY_ORDER[a.severity] - SEVERITY_ORDER[b.severity]);
    const head = el("button", { class: "cell-head", title: "Show this cell in the notebook" },
      `Cell ${cell}`, el("span", {}, "show in notebook ↗"));
    head.addEventListener("click", () => inPage((i) => window.__sparkcheckPage.reveal(i), [cell]));
    const box = el("section", { class: "cell" }, head);
    for (const f of items) {
      box.append(el("details", {},
        el("summary", {},
          el("span", { class: `dot ${f.severity}`, title: f.severity }),
          el("span", { class: "rule" }, f.rule),
          el("span", { class: "msg" }, f.message),
          lineLink(cell, f.line)),
        el("div", { class: "body" },
          f.suggestion ? el("p", { class: "how" }, f.suggestion) : null,
          codeBlock(f),
          measureBlock(f, result.install))));
    }
    results.append(box);
  }
}

async function run() {
  $("results").replaceChildren();
  $("summary").hidden = true;
  try {
    const [tab] = await ext.tabs.query({ active: true, currentWindow: true });
    tabId = tab.id;
    setStatus("Reading notebook cells…");
    let page;
    try {
      page = await readCells();
    } catch (e) {
      setStatus("sparkcheck can't read this page (browser pages and the extension store are off-limits).", true);
      return;
    }
    $("site").textContent = page ? page.site : "";
    if (!page || !page.cells.length) {
      setStatus("No notebook code cells found on this page. Open a Jupyter, Databricks or Google Colab notebook and try again.");
      return;
    }
    setStatus(`Analyzing ${page.cells.length} cells… (the first run loads the local analyzer)`);
    const analyzer = await getAnalyzer();
    const result = analyzer.analyze(page.cells, { complexity: $("complexity").checked, all_files: true });
    if (result.error) throw new Error(result.error);
    setStatus("");
    render(result, page);
  } catch (e) {
    setStatus(`Something went wrong: ${e.message || e}`, true);
  }
}

$("complexity").checked = localStorage.getItem(COMPLEXITY_KEY) === "1";
$("complexity").addEventListener("change", () => {
  localStorage.setItem(COMPLEXITY_KEY, $("complexity").checked ? "1" : "0");
  run();
});
$("rerun").addEventListener("click", run);
run();
