"use strict";
/*
 * Runs the bundled sparkcheck package with a local Python interpreter. No network, no files written.
 *
 * Python is started in isolated mode (-I): it ignores PYTHON* environment variables, the user
 * site-packages and the current directory, so a file in the workspace (say, a `json.py`) can never
 * be imported in place of the standard library. The bundled package path is added explicitly.
 */
const { spawn } = require("child_process");
const path = require("path");

const BUNDLED = path.join(__dirname, "..", "python");
const BOOTSTRAP =
  "import sys, runpy; sys.path.insert(0, sys.argv[1]); runpy.run_module('sparkcheck.api', run_name='__main__')";

class PythonError extends Error {}

/**
 * @param {string[]} command  interpreter and leading args, e.g. ["python3"] or ["py", "-3"]
 * @param {object} request    {source, path} or {cells, labels}, plus options
 * @param {{bundled?: string, timeoutMs?: number}} [opts]
 * @returns {Promise<object>} sparkcheck.api result
 */
function analyze(command, request, opts = {}) {
  const bundled = opts.bundled || BUNDLED;
  const timeoutMs = opts.timeoutMs || 20000;
  return new Promise((resolve, reject) => {
    let child;
    try {
      child = spawn(command[0], [...command.slice(1), "-I", "-c", BOOTSTRAP, bundled], {
        windowsHide: true,
        stdio: ["pipe", "pipe", "pipe"],
      });
    } catch (e) {
      reject(new PythonError(`Could not start ${command.join(" ")}: ${e.message}`));
      return;
    }
    const out = [];
    const err = [];
    const timer = setTimeout(() => {
      child.kill();
      reject(new PythonError(`sparkcheck timed out after ${timeoutMs / 1000}s`));
    }, timeoutMs);
    child.stdout.on("data", (d) => out.push(d));
    child.stderr.on("data", (d) => err.push(d));
    child.on("error", (e) => {
      clearTimeout(timer);
      reject(new PythonError(`Could not start ${command.join(" ")}: ${e.code === "ENOENT" ? "not found" : e.message}`));
    });
    child.on("close", () => {
      clearTimeout(timer);
      const text = Buffer.concat(out).toString("utf8");
      try {
        const result = JSON.parse(text);
        if (result.error) reject(new PythonError(`sparkcheck: ${result.error}`));
        else resolve(result);
      } catch (e) {
        const stderr = Buffer.concat(err).toString("utf8").trim().split("\n").slice(-3).join(" ");
        reject(new PythonError(stderr || `Unexpected output from ${command.join(" ")}`));
      }
    });
    child.stdin.end(Buffer.from(JSON.stringify(request), "utf8"));
  });
}

module.exports = { analyze, PythonError, BUNDLED };
