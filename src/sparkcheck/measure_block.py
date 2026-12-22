"""A measuring cell for any rule: copy the user's statements, apply the suggestion to one copy, compare.

measure_cell.py makes compact cells for single expressions. Everything else comes here: loops, functions,
UDF definitions, caching, writes, plain Python. The copies become two functions, `_before` and `_after`:

* writes (`df.write...save()`) become `sparkcheck.run(df)`, which computes everything and stores nothing;
* what the analyzer can't know (a join key, how to rewrite a function) becomes `sparkcheck.todo("FILL IN: ...")`,
  and measure() refuses to run until those are gone;
* code that changes data in a way that can't be redirected gets such a marker too, so it never runs by accident.

Text only; nothing is run here.
"""

from __future__ import annotations

import ast
import builtins
import re

from .edits import OverlappingEdits, apply_edits
from .measure_cell import INSTALL, is_read_only_sql
from .models import Edit, Finding

FILL = "FILL IN: "
_WRITE_END = {"save", "saveAsTable", "insertInto", "parquet", "csv", "json", "orc", "text", "jdbc",
              "append", "overwrite", "overwritePartitions", "create", "createOrReplace", "replace"}
_ACTIONS = {"count", "collect", "show", "take", "first", "head", "toPandas", "isEmpty", "toLocalIterator",
            "collectAsMap", "reduce", "sum", "max", "min", "countByKey", "countByValue", "localCheckpoint", "checkpoint"}
_UNSAFE = {"foreach", "foreachPartition", "foreachBatch", "writeStream", "saveAsTextFile", "saveAsPickleFile",
           "createOrReplaceTempView", "createTempView", "createGlobalTempView", "createOrReplaceGlobalTempView",
           "to_csv", "to_parquet", "to_sql", "to_excel", "to_json", "to_pickle", "write_text", "write_bytes",
           "executemany", "commit", "post", "put", "stop", "dropTempView"}
_MUTATORS = {"append", "extend", "insert", "add", "update", "pop", "remove", "sort", "clear", "setdefault",
             "appendleft", "popleft", "discard", "reverse"}
_DF_METHODS = {"select", "selectExpr", "withColumn", "withColumns", "withColumnRenamed", "filter", "where", "join",
               "crossJoin", "groupBy", "groupby", "agg", "orderBy", "sort", "drop", "dropDuplicates", "distinct",
               "union", "unionByName", "repartition", "coalesce", "write", "rdd", "cache", "persist", "toPandas",
               "sortWithinPartitions", "mapInPandas", "limit", "fillna", "dropna", "isEmpty", "show", "collect"}
_IGNORED_NAMES = set(dir(builtins)) | {"spark", "sc", "sqlContext", "dbutils", "display"}


class _No(Exception):
    """This finding can't be measured; the message says why."""


# ----------------------------------------------------------------------------------------
# Reading the statements
# ----------------------------------------------------------------------------------------

def _start(stmt: ast.stmt) -> int:
    return min([stmt.lineno, *(d.lineno for d in getattr(stmt, "decorator_list", []))])


def _bound_inside(node: ast.AST) -> set[str]:
    """Names bound by a function's own parameters/assignments or by comprehensions: not the notebook's."""
    names: set[str] = set()
    for n in ast.walk(node):
        if isinstance(n, ast.comprehension):
            names |= {t.id for t in ast.walk(n.target) if isinstance(t, ast.Name)}
        elif isinstance(n, ast.arg):
            names.add(n.arg)
    return names


def _events(stmts: list[ast.stmt]):
    """("load" | "store" | "mutate", name) in execution order, for notebook-level names."""
    def expr(node):
        if node is None:
            return
        own = _bound_inside(node)
        for n in ast.walk(node):
            if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load) and n.id not in own:
                yield "load", n.id
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr in _MUTATORS \
                    and isinstance(n.func.value, ast.Name) and n.func.value.id not in own:
                yield "mutate", n.func.value.id
            if isinstance(n, ast.NamedExpr):
                yield "store", n.target.id

    def target(node):
        for n in ast.walk(node):
            if isinstance(n, ast.Name):
                yield ("store" if isinstance(n.ctx, ast.Store) else "load"), n.id
            if isinstance(n, ast.Subscript) and isinstance(n.ctx, ast.Store) and isinstance(n.value, ast.Name):
                yield "mutate", n.value.id

    for s in stmts:
        if isinstance(s, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            own = _bound_inside(s) | {n.id for n in ast.walk(s) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
            for n in ast.walk(s):
                if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load) and n.id not in own | {s.name}:
                    yield "load", n.id
            yield "store", s.name
        elif isinstance(s, (ast.Assign, ast.AnnAssign)):
            yield from expr(s.value)
            for t in (s.targets if isinstance(s, ast.Assign) else [s.target]):
                yield from target(t)
        elif isinstance(s, ast.AugAssign):
            yield from expr(s.value)
            if isinstance(s.target, ast.Name):
                yield "load", s.target.id
            yield from target(s.target)
        elif isinstance(s, (ast.For, ast.AsyncFor)):
            yield from expr(s.iter)
            yield from target(s.target)
            yield from _events(s.body + s.orelse)
        elif isinstance(s, (ast.While, ast.If)):
            yield from expr(s.test)
            yield from _events(s.body + s.orelse)
        elif isinstance(s, (ast.With, ast.AsyncWith)):
            for item in s.items:
                yield from expr(item.context_expr)
                if item.optional_vars is not None:
                    yield from target(item.optional_vars)
            yield from _events(s.body)
        elif isinstance(s, ast.Try):
            yield from _events(s.body + [x for h in s.handlers for x in h.body] + s.orelse + s.finalbody)
        elif isinstance(s, (ast.Import, ast.ImportFrom)):
            for a in s.names:
                yield "store", (a.asname or a.name).split(".")[0]
        else:
            for child in ast.iter_child_nodes(s):
                yield from expr(child)


def _needs(stmts: list[ast.stmt]) -> tuple[list[str], set[str], set[str]]:
    """(names read before they are assigned, names assigned, names changed in place)."""
    needed, stored, mutated = [], set(), set()
    for kind, name in _events(stmts):
        if kind == "store":
            stored.add(name)
        elif kind == "mutate":
            mutated.add(name)
        if kind != "store" and name not in stored and name not in needed:
            needed.append(name)
    return needed, stored, mutated


def _uses(stmt: ast.stmt, name: str) -> bool:
    return any(k == "load" and n == name for k, n in _events([stmt]))


def _defines(stmt: ast.stmt) -> str | None:
    """Name of a function, window or udf that only has an effect once another statement uses it."""
    if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return stmt.name
    if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
        v = stmt.value
        root = v
        while isinstance(root, (ast.Call, ast.Attribute, ast.Subscript)):
            root = root.func if isinstance(root, ast.Call) else root.value
        method = getattr(getattr(v, "func", None), "attr", getattr(getattr(v, "func", None), "id", None))
        if isinstance(v, ast.Lambda) or getattr(root, "id", None) == "Window" or method in {"udf", "pandas_udf", "broadcast"}:
            return stmt.targets[0].id
    return None


# ----------------------------------------------------------------------------------------
# Making a copy that is safe to repeat
# ----------------------------------------------------------------------------------------

class _Safe(ast.NodeTransformer):
    def __init__(self):
        self.unsafe: list[str] = []

    def visit_Call(self, node: ast.Call) -> ast.AST:
        f = node.func
        if isinstance(f, ast.Attribute) and f.attr in _WRITE_END:
            cur: ast.AST = f.value
            while isinstance(cur, (ast.Call, ast.Attribute)):
                attr = cur if isinstance(cur, ast.Attribute) else cur.func
                if isinstance(attr, ast.Attribute) and attr.attr in {"write", "writeTo"}:
                    return ast.Call(ast.Attribute(ast.Name("sparkcheck", ast.Load()), "run", ast.Load()),
                                    [self.visit(attr.value)], [])
                cur = attr.value if isinstance(attr, ast.Attribute) else attr
        if isinstance(f, ast.Name) and f.id == "display" and node.args:
            return self.visit(node.args[0])
        if isinstance(f, ast.Name) and f.id == "open" and any(
                isinstance(a, ast.Constant) and isinstance(a.value, str) and set(a.value) & set("wax+")
                for a in node.args[1:2] + [k.value for k in node.keywords if k.arg == "mode"]):
            self.unsafe.append("open(..., 'w')")
        if isinstance(f, ast.Attribute) and f.attr == "sql" and node.args:
            q = node.args[0]
            text = "".join(n.value for n in ast.walk(q) if isinstance(n, ast.Constant) and isinstance(n.value, str))
            if not is_read_only_sql(text):
                self.unsafe.append("spark.sql(...)")
        return self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> ast.AST:
        if node.attr in _UNSAFE:
            self.unsafe.append(f".{node.attr}")
        return self.generic_visit(node)


def _has_action(node: ast.AST) -> bool:
    for n in ast.walk(node):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
            recv = n.func.value
            grouped = isinstance(recv, ast.Call) and isinstance(recv.func, ast.Attribute) \
                and recv.func.attr in {"groupBy", "groupby", "rollup", "cube"}
            column = isinstance(recv, ast.Name) and recv.id in {"F", "functions", "fn", "f"}
            if n.func.attr == "run" and isinstance(recv, ast.Name) and recv.id == "sparkcheck":
                return True
            if n.func.attr in _ACTIONS and not grouped and not column and not (n.func.attr == "count" and n.args):
                return True
    return False


def _todo(text: str) -> str:
    return f"sparkcheck.todo({FILL + text!r})"


def _results(body: list[ast.stmt]) -> tuple[list[ast.stmt], list[str], bool]:
    """(body, names whose final values are the result, whether the code runs Spark actions itself).

    With actions, only their values count: returning an unused DataFrame would add work the user's code never does.
    """
    acting = [_has_action(s) and not _defines(s) for s in body]   # a broadcast's collect() only prepares data
    acts = any(acting)
    names: list[str] = []

    def add(name):
        if name not in names:
            names.append(name)

    out, count = [], 0
    for i, s in enumerate(body):
        wanted = acting[i] if acts else i == len(body) - 1
        if wanted and isinstance(s, ast.Expr):
            count += 1
            name = f"_result{count}"
            s = ast.Assign([ast.Name(name, ast.Store())], s.value)
            add(name)
        elif wanted and isinstance(s, (ast.Assign, ast.AnnAssign, ast.AugAssign)):
            for t in (s.targets if isinstance(s, ast.Assign) else [s.target]):
                for n in ast.walk(t):
                    if isinstance(n, ast.Name):
                        add(n.id)
        elif wanted and not isinstance(s, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            known = {n for k, n in _events(body[:i]) if k == "store"}
            needed, stored, mutated = _needs([s])
            for n in needed:                      # existed before the block and changed by it
                if n in stored | mutated:
                    add(n)
            for n in sorted((stored | mutated) & known):
                add(n)
        out.append(s)
    return out, names, acts


# ----------------------------------------------------------------------------------------
# Building the cell
# ----------------------------------------------------------------------------------------

def _region(body: list[ast.stmt], lines: list[int]) -> tuple[list[int], str | None]:
    """Indexes of the statements to copy, and the name of a definition nothing uses."""
    where = {ln: i for i, s in enumerate(body) for ln in range(_start(s), s.end_lineno + 1)}
    chosen = {where[ln] for ln in lines if ln in where}
    if not chosen:
        raise _No("sparkcheck couldn't find the statement to copy.")
    unused = None
    while True:
        before = set(chosen)
        unused = None
        for i in sorted(chosen):   # a function or window needs a statement that uses it
            name = _defines(body[i])
            if name and not any(j != i and _uses(body[j], name) for j in chosen):
                use = next((j for j in range(i + 1, len(body)) if _uses(body[j], name)), None)
                if use is None:
                    unused = name
                else:
                    chosen.add(use)
        needed, stored, mutated = _needs([body[i] for i in sorted(chosen)])
        loops = {n for i in chosen if isinstance(body[i], (ast.For, ast.While)) for n in _needs([body[i]])[1]}
        first = min(chosen)
        for name in needed:        # what a loop grows must start from its first value, not the finished one
            if name in mutated or name in stored & loops:
                for j in range(first - 1, -1, -1):
                    s = body[j]
                    if isinstance(s, ast.Assign) and any(isinstance(t, ast.Name) and t.id == name for t in s.targets):
                        if not _uses(s, name):
                            chosen.add(j)
                        break
        if chosen == before:
            return sorted(chosen), unused


def _apply(source_lines: list[str], stmt: ast.stmt, edits: list[Edit], used: set[int]) -> str:
    a, b = _start(stmt), stmt.end_lineno
    text = "".join(source_lines[a - 1:b])
    if not text.endswith("\n"):
        text += "\n"
    inside, head, tail = [], "", ""
    for i, e in enumerate(edits):
        if i in used:
            continue
        if (e.line, e.col) == (e.end_line, e.end_col) and e.col == 0 and e.line in (a, b + 1):
            head, tail = (head + e.text, tail) if e.line == a else (head, tail + e.text)
        elif a <= e.line and e.end_line <= b:
            inside.append(Edit(e.line - a + 1, e.col, e.end_line - a + 1, e.end_col, e.text))
        else:
            continue
        used.add(i)
    return head + apply_edits(text, inside) + tail


def _sample_input(stmts: list[ast.stmt], needed: list[str], skip: set[str]) -> str | None:
    """The DataFrame the code starts from."""
    for s in stmts:
        for n in ast.walk(s):
            if isinstance(n, ast.Attribute) and n.attr in _DF_METHODS and isinstance(n.value, ast.Name) \
                    and n.value.id in needed and n.value.id not in skip:
                return n.value.id
        if isinstance(s, ast.Assign) and isinstance(s.value, ast.Name) and s.value.id in needed and s.value.id not in skip \
                and isinstance(s.targets[0], ast.Name) and _sample_input(stmts[1:], [s.targets[0].id], skip):
            return s.value.id      # out = trips, then a loop that works on `out`
    return None


def _function(name: str, params: list[str], body: list[ast.stmt], markers: list[str], comments: str) -> str:
    fn = ast.FunctionDef(name=name, args=ast.arguments(posonlyargs=[], args=[ast.arg(p) for p in params], kwonlyargs=[],
                                                       kw_defaults=[], defaults=[]),
                         body=[*ast.parse("\n".join(markers)).body, *body], decorator_list=[])
    if hasattr(fn, "type_params") or "type_params" in getattr(ast.FunctionDef, "_fields", ()):
        fn.type_params = []
    text = ast.unparse(ast.fix_missing_locations(ast.Module([fn], [])))
    if comments:
        first, rest = text.split("\n", 1)
        text = first + "\n" + "".join(f"    # {ln}\n" for ln in comments.splitlines()) + rest
    return text


def _build(tree: ast.Module, source: str, f: Finding, where: str) -> str:
    t = f.trial
    if t.get("reason"):
        raise _No(t["reason"])
    if f.rule.startswith("CPX"):
        raise _No("This is about how readable the code is, so there is no speed or result to measure.")
    body = tree.body
    given = t.get("edits") or f.edits
    edits = [e for e in given if not re.match(r"\s*from pyspark\.sql import functions as F\s*$", e.text)]
    lines = [f.line, *t.get("lines", []), *(e.line for e in edits if (e.line, e.col) != (e.end_line, e.end_col))]
    chosen, unused = _region(body, lines)
    old = [body[i] for i in chosen]
    if any(isinstance(n, (ast.Await, ast.Global, ast.Nonlocal, ast.AsyncFor, ast.AsyncWith)) for s in old for n in ast.walk(s)):
        raise _No("The code uses await or global variables, which can't be repeated safely.")
    if any(_start(b) <= a.end_lineno for a, b in zip(body, body[1:]) if a in old or b in old):
        raise _No("Put each statement on its own line first; several share one here.")

    source_lines, used = source.splitlines(keepends=True), set()
    changed = "".join(_apply(source_lines, s, edits, used) for s in old)
    try:
        new = ast.parse(changed).body
        copy = ast.parse("".join(_apply(source_lines, s, [], set()) for s in old)).body
    except SyntaxError:
        raise _No("The suggestion couldn't be combined with this code.") from None

    safe = _Safe()
    copy = [safe.visit(s) for s in copy]
    unsafe = sorted(set(safe.unsafe))
    new = [_Safe().visit(s) for s in new]
    markers = [_todo(f"this code changes data ({', '.join(unsafe)}). Both versions run several times: point them at a "
                     "test copy, then delete this line")] if unsafe else []
    if t.get("workload"):
        copy, new = [], []
    copy, names_a, acts = _results(copy)
    new, names_b, _ = _results(new)
    names = [n for n in names_a if n in names_b]
    if t.get("workload") or unused:
        ask = _todo(t.get("workload") or f"use `{unused}` here the way your notebook does, on your data")
        ending = [f"return {ask}"]
    elif names:
        ending = ["return " + (names[0] if len(names) == 1 else "{" + ", ".join(f"{n!r}: {n}" for n in names) + "}")]
    else:
        ending = []
    tail = ast.parse("def f():\n    " + (ending[0] if ending else "pass")).body[0].body if ending else []

    needed, stored, mutated = _needs(copy)
    params = [n for n in needed if n in stored | mutated and n not in _IGNORED_NAMES]
    imported = {(a.asname or a.name).split(".")[0] for n in ast.walk(tree)
                if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
    defined = {s.name for s in body if isinstance(s, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))}
    # what a broadcast holds is the small side: sample the DataFrame of the statement that uses it
    data = _sample_input(sorted(copy, key=lambda s: _defines(s) is not None), needed, _IGNORED_NAMES | imported | defined)
    if data:
        params = [data] + [p for p in params if p != data]
    last = old[-1].lineno
    stale = [p for p in params if any(k == "store" and n == p for s in body if s.lineno >= min(old[0].lineno, last)
                                      for k, n in _events([s])) or p in mutated]
    note = ""
    if stale:
        shown = ", ".join(f"`{p}`" for p in stale)
        note = (f"The notebook changes {shown} at or after this line. If that code already ran, both versions start from "
                f"the changed data: create {shown} again first for a fair result.")

    after_markers, comments = list(markers), ""
    if not edits and not t.get("after_conf"):
        after_markers.insert(0, _todo("apply the suggestion to the code below, then delete this line"))
        comments = "Suggestion:\n" + re.sub(r"(?m)^# ", "", f.code.strip() or f.suggestion)
    before = _function("_before", params, copy + tail, markers, "")
    after = _function("_after", params, new + tail, after_markers, comments)

    head = [f"# sparkcheck: measure {f.rule} on your data ({where})",
            "# Runs both versions 4 times each in this session. Nothing is saved or sent anywhere.",
            "# First time, run this in a cell of its own:", f"#   {INSTALL}"]
    if FILL in before + after:
        head.append(f"# Before running: replace every {FILL.strip(' :')} marker below. Nothing runs until they are gone.")
    if note:
        head.append(f"# Note: {note}")
    head.append("import sparkcheck")
    code = before + after
    if re.search(r"\bF\.", code) and "F" not in imported:
        head.append("from pyspark.sql import functions as F")
    if re.search(r"\bWindow\.", code) and "Window" not in imported:
        head.append("from pyspark.sql import Window")
    if t.get("setup"):
        head.append(t["setup"])
    call = ["sparkcheck.measure(", "    _before, _after,", f"    rule={f.rule!r}, where={where!r},"]
    if params:
        call.append("    inputs={" + ", ".join(f"{p!r}: {p}" for p in params) + "},")
    if data:
        call.append(f"    sample=0.1,  # starts with 10% of `{data}`; use None for all of it")
    for key in ("before_conf", "after_conf", "changes"):
        if t.get(key):
            call.append(f"    {key}={t[key]!r},")
    if note:
        call.append(f"    note={note!r},")
    return "\n".join(head) + "\n\n\n" + before + "\n\n\n" + after + "\n\n\n" + "\n".join(call) + "\n)\n"


def attach(tree: ast.Module, source: str, findings: list[Finding], locate) -> None:
    """Give every finding a cell, or the reason why there is nothing to measure."""
    for f in findings:
        if f.measure is not None:
            continue
        path, line = locate(f.line)
        where = f"cell {path.rsplit('#cell', 1)[1]}, line {line}" if "#cell" in path else f"line {line}"
        try:
            f.measure = {"text": _build(tree, source, f, where)}
        except _No as e:
            f.measure = {"reason": str(e)}
        except (OverlappingEdits, SyntaxError, ValueError, RecursionError):  # never let this hide a suggestion
            f.measure = {"reason": "sparkcheck couldn't build a test for this code."}
