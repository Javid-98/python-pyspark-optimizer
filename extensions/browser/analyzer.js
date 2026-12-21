/*
 * Runs sparkcheck (the same Python code as the CLI) inside the extension with Pyodide (Python
 * compiled to WebAssembly). Everything is loaded from files shipped in the extension; the
 * extension's content security policy (connect-src 'self') blocks any network request.
 */
"use strict";

// popup.html loads this file and popup.js as classic scripts that share one global scope: names
// declared here must not clash with popup.js (it declares `ext`).
const analyzerExt = globalThis.browser ?? globalThis.chrome;
let analyzerPromise = null;

function getAnalyzer() {
  analyzerPromise ??= createAnalyzer();
  return analyzerPromise;
}

async function readText(path) {
  const res = await fetch(analyzerExt.runtime.getURL(path));
  if (!res.ok) throw new Error(`missing extension file ${path}`);
  return res.text();
}

async function createAnalyzer() {
  // loadPyodide is defined by pyodide/pyodide.js, loaded by popup.html
  const pyodide = await loadPyodide({ indexURL: analyzerExt.runtime.getURL("pyodide/") });
  const files = JSON.parse(await readText("py/files.json"));
  pyodide.FS.mkdirTree("/sparkcheck/sparkcheck");
  for (const name of files) {
    pyodide.FS.writeFile(`/sparkcheck/sparkcheck/${name}`, await readText(`py/sparkcheck/${name}`));
  }
  pyodide.runPython(`
import sys, json
sys.path.insert(0, "/sparkcheck")
import sparkcheck, sparkcheck.api
`);
  const version = pyodide.runPython("sparkcheck.__version__");
  return {
    version,
    analyze(cells, options) {
      pyodide.globals.set("_request", JSON.stringify({ cells, options }));
      return JSON.parse(pyodide.runPython("json.dumps(sparkcheck.api.handle(json.loads(_request)))"));
    },
  };
}
