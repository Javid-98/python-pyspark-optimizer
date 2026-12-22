"""Turn a suggestion into a notebook cell that measures it (see impact.py). Builds text only; runs nothing.

A cell is offered only when both versions are complete, side-effect-free expressions that make sense at
notebook level: no placeholders, no writes, no caching, nothing inside a function or loop.
"""

from __future__ import annotations

import ast
import re

from . import __version__
from .edits import apply_edits
from .models import Edit

INSTALL = f"%pip install git+https://github.com/Javid-98/python-pyspark-optimizer.git@v{__version__}"

_WRITES = {"write", "writeTo", "writeStream"}
_CACHES = {"cache", "persist", "checkpoint", "localCheckpoint"}
_VIEWS = {"createOrReplaceTempView", "createTempView", "createGlobalTempView", "createOrReplaceGlobalTempView"}
_ACTIONS = {"collect", "show", "take", "first", "head", "toPandas", "foreach", "foreachPartition", "toLocalIterator",
            "count", "isEmpty", "explain", "printSchema", "unpersist", "rdd"}
_CUT = _WRITES | _CACHES | _VIEWS | _ACTIONS
_NEVER = _WRITES | _CACHES | _VIEWS | {"collect", "toPandas", "foreach", "foreachPartition"}
_SCOPES = (ast.Lambda, ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)
_NOTEBOOK_LEVEL = (ast.Module, ast.If, ast.With, ast.Try)
_SQL_CHANGES = re.compile(r"\b(insert|update|delete|merge|create|drop|alter|truncate|replace\s+table|overwrite)\b", re.I)


def at_notebook_level(ctx, node: ast.AST) -> bool:
    while node is not None and not isinstance(node, ast.stmt):
        if isinstance(node, _SCOPES):
            return False
        node = ctx.parents.get(node)
    while isinstance(node, ast.stmt):
        if not isinstance(node, (ast.If, ast.With, ast.Try, ast.Assign, ast.AnnAssign, ast.Expr, ast.Assert)):
            return False
        node = ctx.parents.get(node)
    return isinstance(node, _NOTEBOOK_LEVEL)


def _root(node: ast.AST) -> ast.AST:
    while isinstance(node, (ast.Call, ast.Attribute, ast.Subscript)):
        node = node.func if isinstance(node, ast.Call) else node.value
    return node


def _not_data(ctx) -> set[str]:
    """Names that can't be a DataFrame: imports and functions."""
    names = {ctx.F}
    for n in ast.walk(ctx.tree):
        if isinstance(n, (ast.Import, ast.ImportFrom)):
            names.update((a.asname or a.name).split(".")[0] for a in n.names)
        elif isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(n.name)
    return names


def _safe(node: ast.AST) -> bool:
    return not any(isinstance(n, ast.Attribute) and n.attr in _NEVER for n in ast.walk(node)) \
        and not any(isinstance(n, (ast.NamedExpr, ast.Await, ast.Yield, ast.YieldFrom)) for n in ast.walk(node))


def dataframe_expr(ctx, node: ast.AST) -> ast.AST | None:
    """The whole DataFrame expression around `node`, without a trailing .show() / .write... / .cache()."""
    if not at_notebook_level(ctx, node):
        return None
    top = node
    while isinstance(ctx.parents.get(top), (ast.expr, ast.keyword)):
        top = ctx.parents[top]
    inside = lambda n: any(x is node for x in ast.walk(n))  # noqa: E731
    while isinstance(top, ast.Call) and isinstance(top.func, ast.Name) and top is not node:  # display(df...)
        top = next((a for a in top.args if inside(a)), None)
    cur, keep = top, top
    while isinstance(cur, (ast.Call, ast.Attribute, ast.Subscript)):
        if isinstance(cur, ast.Attribute):
            grouped = cur.attr == "count" and isinstance(cur.value, ast.Call) and \
                isinstance(cur.value.func, ast.Attribute) and cur.value.func.attr in {"groupBy", "groupby", "rollup", "cube"}
            if cur.attr in _CUT and not grouped:
                keep = cur.value
        cur = cur.func if isinstance(cur, ast.Call) else cur.value
    if not isinstance(keep, ast.Call) or not isinstance(keep.func, ast.Attribute) or not inside(keep):
        return None
    root = _root(keep)
    if not isinstance(root, ast.Name) or root.id in _not_data(ctx) or not _safe(keep):
        return None
    return keep


def _offset(source: str, line: int, col: int) -> int:
    lines = source.splitlines(keepends=True)
    return sum(len(x) for x in lines[:line - 1]) + len(lines[line - 1].encode("utf-8")[:col].decode("utf-8", "ignore"))


def _rewrite(ctx, expr: ast.AST, edits: list[Edit]) -> str | None:
    """Source of `expr` with the edits that fall inside it applied."""
    start, end = (expr.lineno, expr.col_offset), (expr.end_lineno, expr.end_col_offset)
    mine = [e for e in edits if e is not None and start <= (e.line, e.col) and (e.end_line, e.end_col) <= end]
    if not mine:
        return None
    changed = apply_edits(ctx.source, mine)
    a, b = _offset(ctx.source, *start), _offset(ctx.source, *end)
    return changed[a:b + len(changed) - len(ctx.source)]


def _spec(ctx, expr: ast.AST, before: str, after: str, **extra) -> dict | None:
    try:
        for text in (before, after):
            ast.parse(f"(\n{text}\n)", mode="eval")
    except SyntaxError:
        return None
    root = _root(expr)
    name = root.id if isinstance(root, ast.Name) and root.id not in _not_data(ctx) | {"spark"} else None
    note = ""
    if name:
        stmt = ctx.stmt_of(expr)
        changed = any(isinstance(n, ast.Name) and n.id == name and isinstance(n.ctx, ast.Store)
                      and n.lineno >= stmt.lineno for n in ast.walk(ctx.tree))
        if changed:
            note = (f"The notebook reassigns `{name}` at or after this line. If that code already ran, both versions "
                    f"start from the changed data: load `{name}` again first for a fair result.")
    needs_f = not ctx.has_F and re.search(r"\bF\.", after) is not None
    return {"before": before, "after": after, "input": name, "note": note, "import_f": needs_f, **extra}


def from_edits(ctx, expr: ast.AST | None, edits: list[Edit]) -> dict | None:
    if expr is None or not _safe(expr):
        return None
    after = _rewrite(ctx, expr, edits)
    return _spec(ctx, expr, ctx.seg(expr), after) if after else None


def from_text(ctx, node: ast.AST, after: str, **extra) -> dict | None:
    if not at_notebook_level(ctx, node) or not _safe(node):
        return None
    return _spec(ctx, node, ctx.seg(node), after, **extra)


def is_read_only_sql(text: str) -> bool:
    """Only plain queries may be repeated; `WITH ... INSERT` and friends must not be."""
    return re.match(r"\s*(select|with)\b", text, re.I) is not None and not _SQL_CHANGES.search(text)


def render(spec: dict, rule: str, where: str) -> str:
    """The cell to paste into the notebook."""
    name = spec["input"]
    arg = f" {name}" if name else ""
    lines = [
        f"# sparkcheck: measure {rule} on your data ({where})",
        "# Runs both versions 4 times each in this Spark session. Nothing is saved or sent anywhere.",
        "# First time, run this in a cell of its own:",
        f"#   {INSTALL}",
    ]
    if spec["note"]:
        lines.append(f"# Note: {spec['note']}")
    lines += ["from sparkcheck import measure"]
    if spec["import_f"]:
        lines.append("from pyspark.sql import functions as F")
    lines += ["", "measure(", f"    rule={rule!r}, where={where!r},",
              f"    before=lambda{arg}: (", spec["before"], "    ),",
              f"    after=lambda{arg}: (", spec["after"], "    ),"]
    if name:
        lines += [f"    inputs={{{name!r}: {name}}},",
                  f"    sample=0.1,  # starts with 10% of `{name}`; use None for all of it"]
    if spec.get("keys"):
        lines.append("    keys={" + ", ".join(f"{n!r}: ({src}, [{cols}])" for n, src, cols in spec["keys"]) + "},")
        lines.append(f"    unique={spec['unique']!r},")
    if spec["note"]:
        lines.append(f"    note={spec['note']!r},")
    lines.append(")")
    return "\n".join(lines) + "\n"
