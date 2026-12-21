"use strict";
/*
 * sparkcheck for VS Code: underlines slow PySpark patterns and complex code in Python files and
 * Jupyter notebooks, with the suggestion in the hover. Suggestions only; it never edits your code.
 * Analysis runs locally with your Python (see lib/runner.js); nothing leaves your machine.
 */
const vscode = require("vscode");
const { analyze, PythonError } = require("./lib/runner");
const { byCell, toDiagnosticSpec, hoverMarkdown, suggestedCode } = require("./lib/convert");

let diagnostics;
let status;
let output;
const findingsByUri = new Map(); // uri -> [{ finding, range }]
const timers = new Map();
const generations = new Map();
let workingPython = null; // first default interpreter that worked
let warnedAbout = "";

// ------------------------------------------------------------------------------ python

function config(resource) {
  return vscode.workspace.getConfiguration("sparkcheck", resource);
}

async function pythonFromExtension(resource) {
  const ext = vscode.extensions.getExtension("ms-python.python");
  if (!ext) return null;
  try {
    const api = ext.isActive ? ext.exports : await ext.activate();
    if (api && api.environments && api.environments.getActiveEnvironmentPath) {
      const env = await api.environments.resolveEnvironment(api.environments.getActiveEnvironmentPath(resource));
      const exe = env && env.executable && env.executable.uri && env.executable.uri.fsPath;
      if (exe) return [exe];
    }
    const details = api && api.settings && api.settings.getExecutionDetails && api.settings.getExecutionDetails(resource);
    if (details && details.execCommand && details.execCommand.length) return details.execCommand;
  } catch (e) {
    output.appendLine(`Python extension did not provide an interpreter: ${e.message}`);
  }
  return null;
}

/** Interpreters to try, best first. Untrusted workspaces may only use a path from *user* settings. */
async function pythonCandidates(resource) {
  const trusted = vscode.workspace.isTrusted;
  const inspected = config(resource).inspect("pythonPath");
  const configured = trusted ? config(resource).get("pythonPath") : inspected && inspected.globalValue;
  if (configured) return [[configured]];
  const candidates = [];
  if (trusted) {
    const fromExt = await pythonFromExtension(resource);
    if (fromExt) candidates.push(fromExt);
  }
  if (workingPython) candidates.push(workingPython);
  candidates.push(...(process.platform === "win32" ? [["py", "-3"], ["python"]] : [["python3"], ["python"]]));
  return candidates;
}

async function run(resource, request) {
  const options = {
    complexity: config(resource).get("complexity"),
    all_files: config(resource).get("sparkRulesEverywhere"),
  };
  let lastError;
  for (const cmd of await pythonCandidates(resource)) {
    try {
      const result = await analyze(cmd, { ...request, options });
      if (cmd.length && !workingPython) workingPython = cmd;
      return result;
    } catch (e) {
      lastError = e;
      if (!(e instanceof PythonError) || !/not found/.test(e.message)) break; // only fall through if missing
    }
  }
  throw lastError;
}

// ------------------------------------------------------------------------------ diagnostics

function toDiagnostic(doc, f) {
  const s = toDiagnosticSpec(f);
  const line = Math.min(s.line, Math.max(doc.lineCount - 1, 0));
  const lineEnd = doc.lineAt(line).range.end.character;
  const range = new vscode.Range(line, Math.min(s.col, lineEnd), line, Math.max(Math.min(s.endCol, lineEnd), Math.min(s.col, lineEnd)));
  const d = new vscode.Diagnostic(range, s.message, s.severity);
  d.source = "sparkcheck";
  d.code = s.code;
  return { diagnostic: d, entry: { finding: f, range } };
}

function publish(doc, findings) {
  const converted = findings.map((f) => toDiagnostic(doc, f));
  diagnostics.set(doc.uri, converted.map((c) => c.diagnostic));
  findingsByUri.set(doc.uri.toString(), converted.map((c) => c.entry));
}

function forget(uri) {
  diagnostics.delete(uri);
  findingsByUri.delete(uri.toString());
}

function reportError(e) {
  const msg = e.message || String(e);
  output.appendLine(msg);
  status.text = "$(warning) sparkcheck";
  status.tooltip = msg;
  status.show();
  if (warnedAbout !== msg) {
    warnedAbout = msg;
    vscode.window.showWarningMessage(`sparkcheck could not run: ${msg}`, "Set Python path").then((choice) => {
      if (choice) vscode.commands.executeCommand("workbench.action.openSettings", "sparkcheck.pythonPath");
    });
  }
}

function showCount() {
  const editor = vscode.window.activeTextEditor;
  if (!editor) return status.hide();
  const n = (findingsByUri.get(editor.document.uri.toString()) || []).length;
  status.text = `$(zap) sparkcheck${n ? `: ${n}` : ""}`;
  status.tooltip = n ? `${n} suggestion(s) here. Click to check again.` : "No suggestions here. Click to check again.";
  if (editor.document.languageId === "python") status.show();
  else status.hide();
}

// ------------------------------------------------------------------------------ analysis

function isPythonFile(doc) {
  return doc.languageId === "python" && (doc.uri.scheme === "file" || doc.uri.scheme === "untitled");
}

function notebookOf(doc) {
  return vscode.workspace.notebookDocuments.find((nb) => nb.getCells().some((c) => c.document === doc));
}

function debounce(key, ms, fn) {
  clearTimeout(timers.get(key));
  timers.set(key, setTimeout(() => { timers.delete(key); fn(); }, ms));
}

function nextGeneration(key) {
  const g = (generations.get(key) || 0) + 1;
  generations.set(key, g);
  return () => generations.get(key) === g; // still the latest request?
}

function schedule(doc, ms) {
  if (doc.uri.scheme === "vscode-notebook-cell") {
    const nb = notebookOf(doc);
    if (nb) scheduleNotebook(nb, ms);
    return;
  }
  if (isPythonFile(doc)) debounce(doc.uri.toString(), ms, () => analyzeDocument(doc));
}

function scheduleNotebook(nb, ms) {
  debounce(nb.uri.toString(), ms, () => analyzeNotebook(nb));
}

async function analyzeDocument(doc) {
  if (doc.isClosed) return;
  const isLatest = nextGeneration(doc.uri.toString());
  try {
    const result = await run(doc.uri, { source: doc.getText(), path: doc.fileName });
    if (isLatest() && !doc.isClosed) publish(doc, result.findings.filter((f) => f.cell == null));
    showCount();
  } catch (e) {
    reportError(e);
  }
}

async function analyzeNotebook(nb) {
  const cells = nb.getCells().filter((c) => c.kind === vscode.NotebookCellKind.Code && c.document.languageId === "python");
  if (!cells.length) return;
  const isLatest = nextGeneration(nb.uri.toString());
  try {
    const labels = cells.map((_, i) => i + 1);
    const result = await run(nb.uri, { cells: cells.map((c) => c.document.getText()), labels, path: nb.uri.fsPath });
    if (!isLatest() || nb.isClosed) return;
    const groups = byCell(result);
    cells.forEach((cell, i) => publish(cell.document, groups.get(i + 1) || []));
    showCount();
  } catch (e) {
    reportError(e);
  }
}

function analyzeAllOpen() {
  for (const doc of vscode.workspace.textDocuments) if (isPythonFile(doc)) schedule(doc, 0);
  for (const nb of vscode.workspace.notebookDocuments) scheduleNotebook(nb, 0);
}

function analyzeActive() {
  const nbEditor = vscode.window.activeNotebookEditor;
  if (nbEditor) return analyzeNotebook(nbEditor.notebook);
  const editor = vscode.window.activeTextEditor;
  if (editor) schedule(editor.document, 0);
}

// ------------------------------------------------------------------------------ hover + copy

function entriesAt(doc, position) {
  return (findingsByUri.get(doc.uri.toString()) || []).filter((e) => e.range.start.line === position.line);
}

const hoverProvider = {
  provideHover(doc, position) {
    const entries = entriesAt(doc, position);
    if (!entries.length) return null;
    const md = new vscode.MarkdownString(entries.map((e) => hoverMarkdown(e.finding)).join("\n\n---\n\n"));
    md.isTrusted = false; // no command links from analyzed content
    return new vscode.Hover(md);
  },
};

const codeActionProvider = {
  provideCodeActions(doc, range) {
    const actions = [];
    for (const e of (findingsByUri.get(doc.uri.toString()) || [])) {
      if (e.range.start.line < range.start.line || e.range.start.line > range.end.line) continue;
      const text = suggestedCode(e.finding);
      if (!text) continue;
      const action = new vscode.CodeAction(`sparkcheck: copy suggestion for ${e.finding.rule}`, vscode.CodeActionKind.QuickFix);
      action.command = { title: "Copy suggestion", command: "sparkcheck.copySuggestion", arguments: [text] };
      actions.push(action);
    }
    return actions;
  },
};

// ------------------------------------------------------------------------------ lifecycle

function activate(context) {
  diagnostics = vscode.languages.createDiagnosticCollection("sparkcheck");
  status = vscode.window.createStatusBarItem(vscode.StatusBarAlignment.Right, 50);
  status.command = "sparkcheck.analyze";
  output = vscode.window.createOutputChannel("sparkcheck");
  const runOnType = () => config().get("runOn") === "type";

  context.subscriptions.push(
    diagnostics, status, output,
    vscode.commands.registerCommand("sparkcheck.analyze", analyzeActive),
    vscode.commands.registerCommand("sparkcheck.clear", () => { diagnostics.clear(); findingsByUri.clear(); showCount(); }),
    vscode.commands.registerCommand("sparkcheck.copySuggestion", async (text) => {
      await vscode.env.clipboard.writeText(text);
      vscode.window.setStatusBarMessage("sparkcheck: suggestion copied", 2000);
    }),
    vscode.languages.registerHoverProvider({ language: "python" }, hoverProvider),
    vscode.languages.registerCodeActionsProvider({ language: "python" }, codeActionProvider,
      { providedCodeActionKinds: [vscode.CodeActionKind.QuickFix] }),
    vscode.workspace.onDidOpenTextDocument((doc) => schedule(doc, 0)),
    vscode.workspace.onDidSaveTextDocument((doc) => schedule(doc, 0)),
    vscode.workspace.onDidChangeTextDocument((e) => { if (runOnType()) schedule(e.document, 600); }),
    vscode.workspace.onDidCloseTextDocument((doc) => { if (doc.uri.scheme !== "vscode-notebook-cell") forget(doc.uri); }),
    vscode.workspace.onDidOpenNotebookDocument((nb) => scheduleNotebook(nb, 0)),
    vscode.workspace.onDidSaveNotebookDocument((nb) => scheduleNotebook(nb, 0)),
    vscode.workspace.onDidChangeNotebookDocument((e) => { if (runOnType()) scheduleNotebook(e.notebook, 800); }),
    vscode.workspace.onDidCloseNotebookDocument((nb) => nb.getCells().forEach((c) => forget(c.document.uri))),
    vscode.workspace.onDidChangeConfiguration((e) => { if (e.affectsConfiguration("sparkcheck")) analyzeAllOpen(); }),
    vscode.workspace.onDidGrantWorkspaceTrust(analyzeAllOpen),
    vscode.window.onDidChangeActiveTextEditor(showCount),
  );
  analyzeAllOpen();
}

function deactivate() {
  for (const t of timers.values()) clearTimeout(t);
}

module.exports = { activate, deactivate };
