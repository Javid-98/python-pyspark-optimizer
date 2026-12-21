"""Loading Python sources: .py files, Jupyter/Databricks .ipynb notebooks, suppressions."""

from __future__ import annotations

import ast
import fnmatch
import io
import json
import os
import re
import tokenize
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Iterator

SKIP_DIRS = {
    ".git", ".hg", ".svn", "__pycache__", ".venv", "venv", "env", ".env", ".tox",
    ".nox", "node_modules", "build", "dist", "site-packages", ".mypy_cache",
    ".pytest_cache", ".ipynb_checkpoints",
}

_IGNORE_RE = re.compile(r"sparkcheck:\s*ignore(?:\[([A-Za-z0-9_,\s]+)\])?")


@dataclass
class SourceUnit:
    """One analyzable unit of Python source, with a way to map lines back to the original file."""

    path: str
    text: str
    # For notebooks: combined line number -> (cell index, line within cell)
    cell_map: dict[int, tuple[int, int]] = field(default_factory=dict)
    # Notebook cells left out because they don't parse: (cell, line in cell, column, message)
    invalid_cells: list[tuple[int, int, int, str]] = field(default_factory=list)

    def locate(self, line: int) -> tuple[str, int]:
        if not self.cell_map:
            return self.path, line
        cell, local = self.cell_map.get(line, (0, line))
        return f"{self.path}#cell{cell}", local


# Cell magics whose body is still Python (Jupyter, Synapse/Livy). Any other `%%name` cell is another language.
PYTHON_CELL_MAGICS = {"time", "timeit", "capture", "prun", "python", "python3", "pyspark", "local", "debug"}
# Databricks/Fabric first-line language switches for a whole cell.
OTHER_LANGUAGE_MAGICS = {"sql", "md", "md-sandbox", "scala", "r", "sh", "fs", "html", "spark", "sparksql", "sparkr",
                         "csharp", "configure"}


def load(path: str | os.PathLike) -> SourceUnit:
    p = Path(path)
    # utf-8-sig drops a byte-order mark (common in files saved by Windows editors)
    raw = p.read_text(encoding="utf-8-sig", errors="replace")
    if p.suffix == ".ipynb":
        return _load_notebook(str(p), raw)
    return SourceUnit(path=str(p), text=raw)


def is_python_cell(source: str) -> bool:
    first = next((ln.strip() for ln in source.splitlines() if ln.strip()), "")
    if first.startswith("%%"):
        return first[2:].split()[0].lower() in PYTHON_CELL_MAGICS if first[2:].split() else False
    if first.startswith("%") and first[1:].split():
        return first[1:].split()[0].lower() not in OTHER_LANGUAGE_MAGICS
    return True


def from_cells(path: str, cells: list[str], labels: list[int] | None = None) -> SourceUnit:
    """Join notebook cells into one analyzable unit; findings map back to (cell label, line in cell).

    Non-Python cells (%%sql, Databricks %md ...) are skipped; IPython magics and `!shell` lines are blanked
    so line numbers stay stable.
    """
    labels = labels or list(range(1, len(cells) + 1))
    lines: list[str] = []
    cell_map: dict[int, tuple[int, int]] = {}
    invalid: list[tuple[int, int, int, str]] = []
    for label, src in zip(labels, cells):
        if not is_python_cell(src):
            continue
        cell_lines = ["" if ln.lstrip().startswith(("%", "!")) else ln for ln in src.splitlines()]
        try:  # a half-typed cell must not stop the rest of the notebook from being analyzed
            ast.parse("\n".join(cell_lines))
        except SyntaxError as e:
            invalid.append((label, e.lineno or 1, max((e.offset or 1) - 1, 0), e.msg))
            continue
        for local, ln in enumerate(cell_lines, start=1):
            lines.append(ln)
            cell_map[len(lines)] = (label, local)
        lines.append("")  # cell separator
    return SourceUnit(path=path, text="\n".join(lines) + "\n", cell_map=cell_map or {0: (0, 0)},
                      invalid_cells=invalid)


def _load_notebook(path: str, raw: str) -> SourceUnit:
    nb = json.loads(raw)
    cells = []
    for cell in nb.get("cells", []):
        if cell.get("cell_type") == "code":
            src = cell.get("source", "")
            cells.append("".join(src) if isinstance(src, list) else src)
    return from_cells(path, cells)


def iter_python_files(paths: Iterable[str], exclude: Iterable[str] = ()) -> Iterator[str]:
    excludes = list(exclude)

    def excluded(p: str) -> bool:
        posix = p.replace(os.sep, "/")  # let `--exclude "tests/*"` work with Windows paths too
        return any(fnmatch.fnmatch(posix, pat.replace("\\", "/")) or fnmatch.fnmatch(os.path.basename(p), pat)
                   for pat in excludes)

    for raw in paths:
        if os.path.isfile(raw):
            if not excluded(raw):
                yield raw
            continue
        for root, dirs, files in os.walk(raw):
            dirs[:] = sorted(d for d in dirs if d not in SKIP_DIRS and not excluded(os.path.join(root, d)))
            for name in sorted(files):
                if name.endswith((".py", ".ipynb")):
                    full = os.path.join(root, name)
                    if not excluded(full):
                        yield full


def suppressions(text: str) -> dict[int, set[str]]:
    """Map line -> rule codes suppressed there (empty set means all rules).

    Usage in code:  ``df.collect()  # sparkcheck: ignore[SPK001]``
    """
    out: dict[int, set[str]] = {}
    try:
        for tok in tokenize.generate_tokens(io.StringIO(text).readline):
            if tok.type == tokenize.COMMENT:
                m = _IGNORE_RE.search(tok.string)
                if m:
                    codes = {c.strip().upper() for c in (m.group(1) or "").split(",") if c.strip()}
                    out[tok.start[0]] = codes
    except (tokenize.TokenError, IndentationError, SyntaxError):
        pass
    return out


def is_suppressed(rule: str, line: int, sup: dict[int, set[str]]) -> bool:
    codes = sup.get(line)
    return codes is not None and (not codes or rule in codes)
