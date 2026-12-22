"""JSON API used by the editor and browser extensions.

    analyze_cells(["df = spark.table('t')", "df.toPandas()"])     # a notebook, cell by cell
    analyze_source("x = df.collect()", path="job.py")            # one file

Both return plain dicts (JSON-serializable). Positions are given the way editors count them:
``line`` is 1-based within the file or cell; ``col`` / ``end_col`` are 0-based UTF-16 code units
(what JavaScript strings and VS Code use), not the UTF-8 byte offsets Python's ast reports.

Run as a process:  ``python -m sparkcheck.api < request.json``  where request is
``{"cells": [...]}`` or ``{"source": "...", "path": "x.py"}``, plus optional ``"options"``.
Nothing is written anywhere and no network is used.
"""

from __future__ import annotations

import json
import re
import sys

from . import __version__
from .analyzer import Options, analyze_source as _analyze_unit
from .complexity import ComplexityConfig
from .measure_block import FILL
from .measure_cell import INSTALL, render
from .source import SourceUnit, from_cells


def _options(spark: bool = True, complexity: bool = True, all_files: bool = False,
             select=(), ignore=(), max_cognitive: int = 15, max_cyclomatic: int = 10) -> Options:
    cfg = ComplexityConfig(max_cognitive=max_cognitive, max_cyclomatic=max_cyclomatic)
    return Options(spark=spark, complexity=complexity, all_files=all_files,
                   select={s.upper() for s in select}, ignore={s.upper() for s in ignore}, complexity_config=cfg)


def _utf16_col(line_text: str, byte_col: int) -> int:
    chars = line_text.encode("utf-8")[:byte_col].decode("utf-8", errors="ignore")
    return len(chars.encode("utf-16-le")) // 2


def _utf16_len(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def _measure(f, where: str) -> dict:
    """The cell to paste, how many places the user must fill in first, or why there is no cell."""
    m = f.measure or {}
    text = m.get("text") or (render(m, f.rule, where) if "before" in m else None)
    return {"measure": text, "measure_todo": len(re.findall(rf"todo\(.{FILL}", text)) if text else 0,
            "measure_reason": m.get("reason", "")}


def _result(report, line_text) -> dict:
    findings = []
    for f in report.findings:
        cell = int(f.path.rsplit("#cell", 1)[1]) if "#cell" in f.path else None
        text = line_text(cell, f.line)
        where = f"cell {cell}, line {f.line}" if cell is not None else f"line {f.line}"
        findings.append({
            "rule": f.rule, "severity": f.severity.value, "cell": cell, "line": f.line,
            "col": _utf16_col(text, f.col), "end_col": max(_utf16_len(text.rstrip()), _utf16_col(text, f.col) + 1),
            "message": f.message, "suggestion": f.suggestion, "code": f.code, "diff": f.diff,
            **_measure(f, where),
        })
    functions = []
    for m in report.functions:
        cell = int(m.path.rsplit("#cell", 1)[1]) if "#cell" in m.path else None
        functions.append({"name": m.qualname, "cell": cell, "line": m.line, "grade": m.grade,
                          "cognitive": m.cognitive, "cyclomatic": m.cyclomatic, "big_o": m.big_o})
    return {"version": __version__, "findings": findings, "functions": functions, "install": INSTALL}


def analyze_cells(cells: list[str], *, path: str = "notebook", labels: list[int] | None = None, **options) -> dict:
    """Analyze notebook cells together (so a DataFrame defined in one cell is tracked in the next)."""
    labels = labels or list(range(1, len(cells) + 1))
    by_label = dict(zip(labels, cells))
    report = _analyze_unit(from_cells(path, cells, labels), _options(**options))

    def line_text(cell, line):
        lines = by_label.get(cell, "").splitlines()
        return lines[line - 1] if 0 < line <= len(lines) else ""

    return _result(report, line_text)


def analyze_source(source: str, *, path: str = "<source>", **options) -> dict:
    if source.startswith("\ufeff"):
        source = source[1:]
    if path.endswith(".ipynb"):
        nb = json.loads(source)
        cells = ["".join(c.get("source", "")) if isinstance(c.get("source"), list) else c.get("source", "")
                 for c in nb.get("cells", []) if c.get("cell_type") == "code"]
        return analyze_cells(cells, path=path, **options)
    report = _analyze_unit(SourceUnit(path=path, text=source), _options(**options))
    lines = source.splitlines()

    def line_text(_cell, line):
        return lines[line - 1] if 0 < line <= len(lines) else ""

    return _result(report, line_text)


def handle(request: dict) -> dict:
    options = request.get("options") or {}
    allowed = {"spark", "complexity", "all_files", "select", "ignore", "max_cognitive", "max_cyclomatic"}
    options = {k: v for k, v in options.items() if k in allowed}
    if "cells" in request:
        return analyze_cells(list(request["cells"]), path=request.get("path", "notebook"),
                             labels=request.get("labels"), **options)
    return analyze_source(request.get("source", ""), path=request.get("path", "<source>"), **options)


def main() -> int:
    raw = sys.stdin.buffer.read().decode("utf-8")  # bytes: independent of the console's code page
    try:
        response = handle(json.loads(raw))
    except Exception as e:  # noqa: BLE001 - report every failure as JSON to the caller
        response = {"version": __version__, "error": f"{type(e).__name__}: {e}"}
    sys.stdout.buffer.write(json.dumps(response, ensure_ascii=True).encode("ascii"))
    sys.stdout.flush()
    return 0 if "error" not in response else 1


if __name__ == "__main__":
    sys.exit(main())
