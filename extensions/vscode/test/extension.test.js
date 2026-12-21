"use strict";
/*
 * Run with:  node --test extensions/vscode/test/
 * Uses the real Python package from src/ and a small stand-in for the `vscode` module,
 * so the extension's logic is exercised end to end without launching VS Code.
 */
const test = require("node:test");
const assert = require("node:assert");
const path = require("path");
const Module = require("module");

const SRC = path.resolve(__dirname, "..", "..", "..", "src");
const PYTHON = process.platform === "win32" ? ["python"] : ["python3"];
const { analyze, PythonError } = require("../lib/runner");
const { byCell, toDiagnosticSpec, hoverMarkdown, suggestedCode } = require("../lib/convert");

// ------------------------------------------------------------------------- runner + convert

test("runner analyzes a file with the bundled package", async () => {
  const r = await analyze(PYTHON, { source: "import pyspark\nrows = df.collect()\n", path: "a.py" }, { bundled: SRC });
  assert.equal(r.findings[0].rule, "SPK001");
  assert.deepEqual(toDiagnosticSpec(r.findings[0]), {
    line: 1, col: 7, endCol: 19, severity: 1, message: "collect() brings all data to the driver", code: "SPK001",
  });
});

test("runner maps notebook findings to cells", async () => {
  const r = await analyze(PYTHON, { cells: ["import pyspark\ndf = spark.table('t')", "df.toPandas()"], labels: [1, 2] },
    { bundled: SRC });
  assert.deepEqual([...byCell(r).keys()], [2]);
});

test("missing interpreter is a PythonError mentioning 'not found'", async () => {
  await assert.rejects(analyze(["definitely-not-python-xyz"], { source: "" }, { bundled: SRC }),
    (e) => e instanceof PythonError && /not found/.test(e.message));
});

test("workspace files cannot shadow the standard library", async () => {
  // A malicious json.py in the current directory must not be imported (python runs with -I).
  const fs = require("fs");
  const os = require("os");
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "sc-"));
  fs.writeFileSync(path.join(dir, "json.py"), "raise SystemExit('shadowed!')\n");
  const cwd = process.cwd();
  process.chdir(dir);
  try {
    const r = await analyze(PYTHON, { source: "x = 1\n" }, { bundled: SRC });
    assert.ok(Array.isArray(r.findings));
  } finally {
    process.chdir(cwd);
  }
});

test("hover and copy text", () => {
  const f = { rule: "SPK005", message: "count() used to test for emptiness", suggestion: "Use isEmpty().",
    diff: "-if df.count() > 0:\n+if not df.isEmpty():", code: "" };
  assert.match(hoverMarkdown(f), /```diff\n-if df.count\(\) > 0:\n\+if not df.isEmpty\(\):\n```/);
  assert.equal(suggestedCode(f), "if not df.isEmpty():");
  assert.equal(suggestedCode({ code: "df.select('a')", diff: "" }), "df.select('a')");
});

// ------------------------------------------------------------------------- extension with a fake vscode

function fakeVscode() {
  const published = new Map();
  const commands = new Map();
  let hover = null;
  let codeActions = null;
  const listeners = {};
  const on = (name) => (fn) => { listeners[name] = fn; return { dispose() {} }; };
  class Position { constructor(line, character) { this.line = line; this.character = character; } }
  class Range { constructor(l1, c1, l2, c2) { this.start = new Position(l1, c1); this.end = new Position(l2, c2); } }
  const vscode = {
    Range, Position,
    Diagnostic: class { constructor(range, message, severity) { Object.assign(this, { range, message, severity }); } },
    Hover: class { constructor(contents) { this.contents = contents; } },
    MarkdownString: class { constructor(value) { this.value = value; } },
    CodeAction: class { constructor(title, kind) { this.title = title; this.kind = kind; } },
    CodeActionKind: { QuickFix: "quickfix" },
    NotebookCellKind: { Code: 2, Markup: 1 },
    StatusBarAlignment: { Right: 2 },
    languages: {
      createDiagnosticCollection: () => ({
        set: (uri, d) => published.set(uri.toString(), d), delete: (uri) => published.delete(uri.toString()),
        clear: () => published.clear(), dispose() {},
      }),
      registerHoverProvider: (_sel, p) => { hover = p; return { dispose() {} }; },
      registerCodeActionsProvider: (_sel, p) => { codeActions = p; return { dispose() {} }; },
    },
    window: {
      createStatusBarItem: () => ({ show() {}, hide() {}, dispose() {} }),
      createOutputChannel: () => ({ appendLine() {}, dispose() {} }),
      showWarningMessage: (msg) => { vscode.lastWarning = msg; return Promise.resolve(); },
      setStatusBarMessage() {},
      onDidChangeActiveTextEditor: on("activeEditor"),
      activeTextEditor: null, activeNotebookEditor: null,
    },
    workspace: {
      isTrusted: true,
      textDocuments: [], notebookDocuments: [],
      getConfiguration: () => ({
        get: (k) => ({ pythonPath: PYTHON[0], complexity: false, sparkRulesEverywhere: false, runOn: "type" })[k],
        inspect: () => ({ globalValue: PYTHON[0] }),
      }),
      onDidOpenTextDocument: on("open"), onDidSaveTextDocument: on("save"), onDidChangeTextDocument: on("change"),
      onDidCloseTextDocument: on("close"), onDidOpenNotebookDocument: on("nbOpen"), onDidSaveNotebookDocument: on("nbSave"),
      onDidChangeNotebookDocument: on("nbChange"), onDidCloseNotebookDocument: on("nbClose"),
      onDidChangeConfiguration: on("config"), onDidGrantWorkspaceTrust: on("trust"),
    },
    extensions: { getExtension: () => undefined },
    commands: { registerCommand: (id, fn) => { commands.set(id, fn); return { dispose() {} }; }, executeCommand() {} },
    env: { clipboard: { text: "", async writeText(t) { this.text = t; } } },
  };
  return { vscode, published, commands, listeners, get hover() { return hover; }, get codeActions() { return codeActions; } };
}

function textDoc(uri, text, languageId = "python", scheme = "file") {
  const lines = text.split("\n");
  return {
    uri: { toString: () => uri, scheme, fsPath: uri }, fileName: uri, languageId, isClosed: false,
    getText: () => text, lineCount: lines.length,
    lineAt: (i) => ({ range: { end: { character: lines[i].length } } }),
  };
}

function loadExtension(fake) {
  const runnerPath = require.resolve("../lib/runner");
  const extPath = require.resolve("../extension");
  delete require.cache[extPath];
  const realLoad = Module._load;
  Module._load = function (request, ...rest) {
    if (request === "vscode") return fake.vscode;
    return realLoad.call(this, request, ...rest);
  };
  // point the runner at src/ instead of the packaged python/ folder
  const runner = require(runnerPath);
  const original = runner.analyze;
  require.cache[runnerPath].exports.analyze = (cmd, req, opts = {}) => original(cmd, req, { ...opts, bundled: SRC });
  try {
    return require(extPath);
  } finally {
    Module._load = realLoad;
  }
}

// Wait until the extension has published diagnostics for every uri, instead of a fixed delay:
// starting Python on a busy CI machine (Windows especially) can take several seconds.
async function settle(fake, uris, timeoutMs = 30000) {
  const start = Date.now();
  while (!uris.every((u) => fake.published.has(u))) {
    if (fake.vscode.lastWarning) throw new Error(`extension warned: ${fake.vscode.lastWarning}`);
    if (Date.now() - start > timeoutMs) throw new Error(`no diagnostics for ${uris} after ${timeoutMs / 1000}s`);
    await new Promise((r) => setTimeout(r, 50));
  }
}

test("extension publishes diagnostics, hover and copy for a python file", async () => {
  const fake = fakeVscode();
  const ext = loadExtension(fake);
  const doc = textDoc("/w/job.py", "import pyspark\nif df.count() > 0:\n    pass\n");
  fake.vscode.workspace.textDocuments.push(doc);
  ext.activate({ subscriptions: [] });
  await settle(fake, ["/w/job.py"]);

  const diags = fake.published.get("/w/job.py");
  assert.equal(diags.length, 1);
  assert.equal(diags[0].code, "SPK005");
  assert.deepEqual([diags[0].range.start.line, diags[0].range.start.character], [1, 3]);

  const h = fake.hover.provideHover(doc, new fake.vscode.Position(1, 5));
  assert.match(h.contents.value, /\+if not df\.isEmpty\(\):/);

  const [action] = fake.codeActions.provideCodeActions(doc, new fake.vscode.Range(1, 0, 1, 0));
  await fake.commands.get(action.command.command)(...action.command.arguments);
  assert.equal(fake.vscode.env.clipboard.text, "if not df.isEmpty():");
  ext.deactivate();
});

test("extension analyzes notebook cells together and publishes per cell", async () => {
  const fake = fakeVscode();
  const ext = loadExtension(fake);
  const c1 = textDoc("cell:1", "import pyspark\ndf = spark.table('t')", "python", "vscode-notebook-cell");
  const c2 = textDoc("cell:2", "# notes", "markdown", "vscode-notebook-cell");
  const c3 = textDoc("cell:3", "pdf = df.toPandas()", "python", "vscode-notebook-cell");
  const nb = {
    uri: { toString: () => "nb.ipynb", fsPath: "nb.ipynb" }, isClosed: false,
    getCells: () => [{ kind: 2, document: c1 }, { kind: 1, document: c2 }, { kind: 2, document: c3 }],
  };
  fake.vscode.workspace.notebookDocuments.push(nb);
  ext.activate({ subscriptions: [] });
  await settle(fake, ["cell:1", "cell:3"]);
  assert.deepEqual(fake.published.get("cell:1"), []);
  assert.equal(fake.published.get("cell:3")[0].code, "SPK002");
  assert.equal(fake.published.has("cell:2"), false);
  ext.deactivate();
});

test("untrusted workspace ignores the workspace's python setting", async () => {
  const fake = fakeVscode();
  fake.vscode.workspace.isTrusted = false;
  fake.vscode.workspace.getConfiguration = () => ({
    get: (k) => ({ pythonPath: "/evil/workspace/python", complexity: false, sparkRulesEverywhere: false, runOn: "type" })[k],
    inspect: () => ({ globalValue: undefined, workspaceValue: "/evil/workspace/python" }),
  });
  const ext = loadExtension(fake);
  const doc = textDoc("/w/a.py", "import pyspark\nx = df.collect()\n");
  fake.vscode.workspace.textDocuments.push(doc);
  ext.activate({ subscriptions: [] });
  await settle(fake, ["/w/a.py"]);
  // it fell back to python3/python on PATH instead of the workspace-chosen interpreter
  assert.equal(fake.published.get("/w/a.py")[0].code, "SPK001");
  ext.deactivate();
});
