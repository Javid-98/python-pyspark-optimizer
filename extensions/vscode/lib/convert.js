"use strict";
/* Pure helpers (no `vscode` import) so they can be unit-tested with plain Node. */

const SEVERITY = { error: 0, warning: 1, info: 2 }; // = vscode.DiagnosticSeverity Error/Warning/Information

/** Group findings by cell label (null for a plain file). */
function byCell(result) {
  const groups = new Map();
  for (const f of result.findings || []) {
    const key = f.cell == null ? null : f.cell;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(f);
  }
  return groups;
}

/** Plain description of a diagnostic range/severity, turned into vscode objects by the extension. */
function toDiagnosticSpec(f) {
  return {
    line: Math.max(f.line - 1, 0),
    col: f.col,
    endCol: Math.max(f.end_col, f.col + 1),
    severity: SEVERITY[f.severity] ?? 2,
    message: f.message,
    code: f.rule,
  };
}

/** Markdown shown when hovering a finding. Suggestions only: nothing is applied to the file. */
function hoverMarkdown(f) {
  const parts = [`**sparkcheck ${f.rule}** · ${f.message}`];
  if (f.suggestion) parts.push(f.suggestion);
  if (f.diff) parts.push("Suggested change:\n```diff\n" + f.diff + "\n```");
  else if (f.code) parts.push("Suggestion:\n```python\n" + f.code + "\n```");
  return parts.join("\n\n");
}

/** The code a user would copy: the `+` lines of a diff, or the suggested code. */
function suggestedCode(f) {
  if (f.diff) return f.diff.split("\n").filter((l) => l.startsWith("+")).map((l) => l.slice(1)).join("\n");
  return f.code || "";
}

module.exports = { byCell, toDiagnosticSpec, hoverMarkdown, suggestedCode };
