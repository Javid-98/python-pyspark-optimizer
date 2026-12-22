"""Rules for techniques from *High Performance Spark* (2nd ed.): joins, partition-level work,
per-record setup, growing aggregations and parameterized SQL (SPK021-SPK026).

Mixed into the main Spark visitor; every check reads the syntax tree only.
"""

from __future__ import annotations

import ast
import re

from . import measure_cell
from .measure_block import _todo as todo

# Calls that create something expensive: doing them once per record instead of once per partition
# or batch is a classic slowdown (connections, clients, model loading).
SETUP_CALLS = {
    "connect", "create_engine", "Session", "Client", "client", "resource", "MongoClient", "Redis", "StrictRedis",
    "KafkaProducer", "KafkaConsumer", "load_model", "from_pretrained", "pipeline", "SentenceTransformer",
}
SETUP_QUALIFIED = {("joblib", "load"), ("pickle", "load"), ("torch", "load"), ("cloudpickle", "load"),
                   ("pyfunc", "load_model"), ("boto3", "client"), ("boto3", "resource")}
HTTP_CALLS = {("requests", "get"), ("requests", "post"), ("requests", "put"), ("httpx", "get"), ("httpx", "post")}
PER_RECORD_RDD = {"map", "flatMap", "filter", "foreach", "mapValues", "flatMapValues"}
PARTITION_FUNCS = {"mapPartitions", "mapPartitionsWithIndex", "foreachPartition", "mapInPandas", "mapInArrow"}
GROWING_AGGS = {"reduceByKey", "foldByKey", "aggregateByKey", "combineByKey"}
# SQL keywords after which an f-string value is a table / view name, not a value
IDENTIFIER_BEFORE = re.compile(r"\b(from|join|into|table|update|exists)\s*$", re.I)
VALUE_BEFORE = re.compile(r"(=|<|>|<=|>=|<>|!=|\(|,|\bin\s*\(|\blike|\bbetween|\band|\blimit|\bthen|\belse|\bwhen)\s*$",
                          re.I)


def _dotted(node: ast.AST) -> tuple[str, ...]:
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
    return tuple(reversed(parts))


def setup_call(fn_body: ast.AST) -> ast.Call | None:
    """First call in `fn_body` that creates a connection / client / model, if any."""
    for n in ast.walk(fn_body):
        if not isinstance(n, ast.Call):
            continue
        name = _dotted(n.func)
        if not name:
            continue
        if name[-1] in SETUP_CALLS or name[-2:] in SETUP_QUALIFIED or name[-2:] in HTTP_CALLS:
            return n
    return None


def _has_equality(cond: ast.AST) -> bool:
    """Does a join condition contain `x == y` between two non-constant sides (an equi-join key)?"""
    def const(n):
        return isinstance(n, ast.Constant) or (isinstance(n, ast.Call) and _dotted(n.func)[-1:] == ("lit",))
    for n in ast.walk(cond):
        if isinstance(n, ast.Compare) and any(isinstance(op, ast.Eq) for op in n.ops):
            sides = [n.left, *n.comparators]
            if sum(not const(s) for s in sides) >= 2:
                return True
        if isinstance(n, ast.Call) and _dotted(n.func)[-1:] == ("eqNullSafe",):
            return True
    return False


def _returns_list_of(fn: ast.AST, param: str) -> ast.AST | None:
    """The node in a partition function that turns the whole partition iterator into one collection."""
    for n in ast.walk(fn):
        if isinstance(n, ast.Call) and n.args and isinstance(n.args[0], ast.Name) and n.args[0].id == param:
            name = _dotted(n.func)
            if name and name[-1] in {"list", "sorted", "tuple", "concat", "DataFrame", "array", "set"}:
                return n
        if isinstance(n, ast.ListComp) and any(isinstance(g.iter, ast.Name) and g.iter.id == param
                                               for g in n.generators):
            return n
    # result = [] ; for x in param: result.append(...) ; return result
    appended = set()
    for n in ast.walk(fn):
        if isinstance(n, ast.For) and isinstance(n.iter, ast.Name) and n.iter.id == param:
            for m in ast.walk(n):
                if isinstance(m, ast.Call) and isinstance(m.func, ast.Attribute) and m.func.attr in {"append", "extend"} \
                        and isinstance(m.func.value, ast.Name):
                    appended.add(m.func.value.id)
    for n in ast.walk(fn):
        if isinstance(n, ast.Return) and isinstance(n.value, ast.Name) and n.value.id in appended:
            return n
    return None


def _grows(fn: ast.AST, zero: ast.AST | None = None) -> bool:
    """Does a combine function / zero value build a collection that grows with every value?"""
    if zero is not None and (isinstance(zero, (ast.List, ast.Set)) or
                             (isinstance(zero, ast.Call) and _dotted(zero.func)[-1:] in {("list",), ("set",)})):
        return True
    if not isinstance(fn, ast.Lambda):
        return False
    body = fn.body
    if isinstance(body, (ast.List, ast.ListComp)):           # lambda v: [v]
        return True
    for n in ast.walk(body):
        if isinstance(n, ast.BinOp) and isinstance(n.op, (ast.Add, ast.BitOr)) and \
                any(isinstance(s, (ast.List, ast.Set, ast.ListComp)) for s in (n.left, n.right)):
            return True
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr in {"append", "extend", "union"}:
            return True
    return False


def _values_are_lists(call: ast.Call) -> bool:
    """`rdd.map(lambda r: (k, [v])).reduceByKey(...)`: values wrapped in single-element lists."""
    from .spark_rules import _inner_calls, _method
    for inner in _inner_calls(call):
        if _method(inner) in {"map", "mapValues"} and inner.args and isinstance(inner.args[0], ast.Lambda):
            body = inner.args[0].body
            if _method(inner) == "mapValues" and isinstance(body, (ast.List, ast.ListComp)):
                return True
            if isinstance(body, ast.Tuple) and len(body.elts) == 2 and isinstance(body.elts[1], (ast.List, ast.ListComp)):
                return True
    return False


class PracticesMixin:
    """SPK021-SPK026. Expects `self.ctx`, `self.add`, `self._functions` from the Spark visitor."""

    # -- entry point from visit_Call -------------------------------------------------------
    def _practice_rules(self, node: ast.Call, name: str | None, is_method: bool, recv: str, chain: list[str]) -> None:
        if not is_method:
            if name == "udf" and node.args:
                self._setup_in(node, node.args[0], "udf")
            return
        if name == "join" and len(node.args) + len(node.keywords) >= 1:
            self._non_equi_join(node, recv)
        elif name == "agg":
            self._agg_after_join(node)
        elif name in PARTITION_FUNCS and node.args:
            self._partition_function(node, name)
        elif name in PER_RECORD_RDD and node.args and ("rdd" in chain or "parallelize" in chain or
                                                     "textFile" in chain or "sparkContext" in chain):
            self._setup_in(node, node.args[0], name)
        elif name in GROWING_AGGS and node.args:
            self._growing_aggregation(node, name, recv)
        elif name == "sql" and node.args and self._spark_receiver(node):
            self._formatted_sql(node)

    def _function_of(self, arg: ast.AST) -> ast.AST | None:
        if isinstance(arg, ast.Lambda):
            return arg
        if isinstance(arg, ast.Name):
            return self._functions.get(arg.id)
        return None

    # -- SPK021: join condition without equality ----------------------------------------------
    def _non_equi_join(self, node: ast.Call, recv: str) -> None:
        c = self.ctx
        cond = node.args[1] if len(node.args) > 1 else next((k.value for k in node.keywords if k.arg == "on"), None)
        if cond is None or isinstance(cond, (ast.Constant, ast.List, ast.Tuple, ast.Name)):
            return  # column names, or a variable we can't see into
        if _has_equality(cond):
            return
        other = c.seg(node.args[0]) if node.args else "other"
        # `&` binds tighter than comparisons: wrap anything but an `&` chain or a function call
        anded = isinstance(cond, ast.BinOp) and isinstance(cond.op, ast.BitAnd)
        extra = c.seg(cond) if anded or isinstance(cond, ast.Call) else f"({c.seg(cond)})"
        left = c.seg(node.func.value) if isinstance(node.func.value, ast.Name) else "left"
        self.add("SPK021", node, f"`{c.seg(cond)}` has no equality between the two sides", snippet=(
            f"# join on an equal key first, keep your condition as an extra filter:\n"
            f"{recv}.join({other}, ({left}[\"<key>\"] == {other}[\"<key>\"]) & {extra})\n"
            f"# time ranges: add a bucket column on both sides (e.g. the date) and use it as <key>"),
            trial={"edits": [c.replace(cond, f"({left}[{todo('a key column of the left side')}] == "
                                             f"{other}[{todo('the matching column of the right side')}]) & {extra}")]})

    # -- SPK022: aggregate right after a join on the same key ---------------------------------
    def _agg_after_join(self, node: ast.Call) -> None:
        from .spark_rules import _method
        c = self.ctx
        group = node.func.value
        if not (isinstance(group, ast.Call) and _method(group) in {"groupBy", "groupby"} and group.args):
            return
        join = group.func.value
        if not (isinstance(join, ast.Call) and _method(join) == "join" and join.args):
            return
        on = join.args[1] if len(join.args) > 1 else next((k.value for k in join.keywords if k.arg == "on"), None)
        keys = [on] if isinstance(on, ast.Constant) else list(on.elts) if isinstance(on, (ast.List, ast.Tuple)) else []
        key_values = [k.value for k in keys if isinstance(k, ast.Constant)]
        group_values = [a.value for a in group.args if isinstance(a, ast.Constant)]
        if not key_values or sorted(key_values) != sorted(group_values):
            return
        left, right = c.seg(join.func.value), c.seg(join.args[0])
        keys_src = ", ".join(c.seg(a) for a in group.args)
        on_src = c.seg(on)
        how = [c.seg(a) for a in join.args[2:]] + [f"{k.arg}={c.seg(k.value)}" for k in join.keywords if k.arg != "on"]
        how_src = "".join(f", {h}" for h in how)
        aggs = ", ".join(c.seg(a) for a in node.args)
        # .select(keys): the original result has no other columns from the right side
        new = f"{left}.groupBy({keys_src}).agg({aggs}).join({right}.select({keys_src}), {on_src}{how_src})"
        names = [n.id if isinstance(n, ast.Name) else label
                 for n, label in ((join.func.value, "left side"), (join.args[0], "joined side"))]
        cell = None
        if len(set(names)) == 2 and all(isinstance(a, ast.Constant) for a in group.args):
            cell = measure_cell.from_text(c, node, new, keys=[(names[0], left, keys_src), (names[1], right, keys_src)],
                                          unique=[names[1]])
        self.add("SPK022", node, f"{left} is joined, then grouped by the join key", measure=cell, snippet=(
            f"# if the aggregated columns come from `{left}` and `{right}` has one row per key,\n"
            f"# aggregate first so the join shuffles one row per key instead of every row:\n{new}"))

    # -- SPK023: whole partition materialized ---------------------------------------------------
    def _partition_function(self, node: ast.Call, name: str) -> None:
        fn = self._function_of(node.args[0])
        if fn is None or not fn.args.args:
            return
        param = fn.args.args[-1].arg if name == "mapPartitionsWithIndex" else fn.args.args[0].arg
        hit = _returns_list_of(fn, param)
        if hit is None:
            return
        c = self.ctx
        fname = getattr(fn, "name", "f")
        edits = []
        if isinstance(hit, ast.ListComp) and isinstance(c.parents.get(hit), ast.Return):
            seg = c.seg(hit)
            if seg.startswith("[") and seg.endswith("]"):
                edits = [c.replace(hit, "(" + seg[1:-1] + ")")]
        pandas = name in {"mapInPandas", "mapInArrow"}
        snippet = (f"def {fname}({param}):\n"
                   f"    for batch in {param}:          # one Arrow batch at a time\n"
                   f"        yield <transform batch>\n" if pandas else
                   f"def {fname}({param}):\n"
                   f"    for row in {param}:            # one record at a time; Spark can spill the rest\n"
                   f"        yield <transform row>\n")
        if edits:
            snippet = f"return {'(' + c.seg(hit)[1:-1] + ')'}   # a generator instead of a list"
        self.add("SPK023", hit, f"{fname}() builds `{c.seg(hit)[:60]}` from the whole partition",
                 snippet=snippet, edits=edits)

    # -- SPK024: expensive setup per record -------------------------------------------------------
    def _setup_in(self, node: ast.AST, arg: ast.AST, where: str) -> None:
        fn = self._function_of(arg)
        if fn is not None:
            self._report_setup(fn, where)

    def _report_setup(self, fn: ast.AST, where: str) -> None:
        call = setup_call(fn)
        if call is None or id(call) in self._setup_reported:
            return
        self._setup_reported.add(id(call))
        c = self.ctx
        setup = c.seg(call)
        fname = getattr(fn, "name", "f")
        http = _dotted(call.func)[-2:] in HTTP_CALLS
        if where in {"udf", "pandas_udf"}:
            snippet = (f"@pandas_udf(\"<return type>\")\n"
                       f"def {fname}(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:\n"
                       f"    resource = {setup}   # once per task, not once per row\n"
                       f"    for s in batches:\n"
                       f"        yield s.map(lambda value: <use resource>)")
        elif where == "foreach":
            snippet = (f"def save_partition(rows):\n"
                       f"    resource = {setup}   # once per partition\n"
                       f"    for row in rows:\n"
                       f"        <use resource>\n"
                       f"rdd.foreachPartition(save_partition)")
        else:
            snippet = (f"def per_partition(rows):\n"
                       f"    resource = {setup}   # once per partition\n"
                       f"    for row in rows:\n"
                       f"        yield <use resource>\n"
                       f"rdd.mapPartitions(per_partition)")
        what = "an HTTP request" if http else f"`{setup[:50]}`"
        self.add("SPK024", call, f"{what} runs for every record in {fname}()", snippet=snippet)

    # -- SPK025: aggregation whose accumulator grows ----------------------------------------------
    def _growing_aggregation(self, node: ast.Call, name: str, recv: str) -> None:
        a = node.args
        grows = {
            "reduceByKey": lambda: _grows(a[0]) or _values_are_lists(node),
            "foldByKey": lambda: len(a) > 1 and _grows(a[1], a[0]),
            "aggregateByKey": lambda: len(a) > 1 and (_grows(a[1], a[0])),
            "combineByKey": lambda: _grows(a[0]),
        }[name]()
        if not grows:
            return
        self.add("SPK025", node, f"{name}() collects every value of a key into one list", snippet=(
            f"# reduce to a fixed-size value per key instead (count, sum, max, top N):\n"
            f"{recv}.mapValues(lambda v: 1).reduceByKey(lambda a, b: a + b)      # count per key\n"
            f"# or, as a DataFrame, keep at most N values per key with a window (see SPK015)"),
            trial={"edits": [self.ctx.replace(node, f"{recv}.mapValues(lambda v: 1).reduceByKey(lambda a, b: a + b)")],
                   "changes": "it returns a count per key instead of the list"})

    # -- SPK026: SQL built with string formatting -------------------------------------------------
    def _spark_receiver(self, node: ast.Call) -> bool:
        recv = node.func.value
        return (isinstance(recv, ast.Name) and recv.id in {"spark", "session", "sqlContext", "sqlCtx"}) or \
               (isinstance(recv, ast.Attribute) and recv.attr in {"sparkSession", "spark"})

    def _formatted_sql(self, node: ast.Call) -> None:
        q = node.args[0]
        if any(k.arg in {"args", "kwargs"} for k in node.keywords) or len(node.args) > 1:
            return
        kind = None
        if isinstance(q, ast.JoinedStr) and any(isinstance(v, ast.FormattedValue) for v in q.values):
            kind = "f-string"
        elif isinstance(q, ast.Call) and isinstance(q.func, ast.Attribute) and q.func.attr == "format" \
                and isinstance(q.func.value, ast.Constant) and isinstance(q.func.value.value, str):
            kind = ".format()"
        elif isinstance(q, ast.BinOp) and isinstance(q.op, (ast.Mod, ast.Add)) and \
                any(isinstance(s, ast.Constant) and isinstance(s.value, str) for s in (q.left, q.right)):
            kind = "% formatting" if isinstance(q.op, ast.Mod) else "string concatenation"
        if kind is None:
            return
        c = self.ctx
        parameterized = self._parameterize(q) if kind == "f-string" else None
        if parameterized:
            text, args = parameterized
            new = f"{c.seg(node.func)}({c.lit(text)}, args={{{', '.join(f'{c.lit(k)}: {v}' for k, v in args)}}})"
            query = "".join(v.value for v in q.values if isinstance(v, ast.Constant))
            cell = measure_cell.from_text(c, node, new) if measure_cell.is_read_only_sql(query) else None
            self.add("SPK026", node, f"query built with an {kind}", snippet=new, edits=[c.replace(node, new)],
                     measure=cell)
        else:
            self.add("SPK026", node, f"query built with {kind}", snippet=(
                "spark.sql(\"SELECT * FROM IDENTIFIER(:table) WHERE id = :id\", args={\"table\": table, \"id\": id})\n"
                "# values become :name markers; table/column names go through IDENTIFIER(:name)"))

    def _parameterize(self, q: ast.JoinedStr) -> tuple[str, list[tuple[str, str]]] | None:
        """f"... = '{x}' AND t > {y}" -> ("... = :x AND t > :y", [("x", "x"), ("y", "y")]); None if unsure."""
        c = self.ctx
        text, args, names = "", [], set()
        values = q.values
        i = 0
        while i < len(values):
            v = values[i]
            if isinstance(v, ast.Constant):
                text += v.value
                i += 1
                continue
            if v.conversion != -1 or v.format_spec is not None:
                return None
            expr = v.value
            name = expr.id if isinstance(expr, ast.Name) else (expr.attr if isinstance(expr, ast.Attribute) else None)
            if name is None or not name.isidentifier():
                name = f"p{len(args)}"
            base, n = name, 1
            while name in names and dict(args).get(name) != c.seg(expr):
                n += 1
                name = f"{base}{n}"
            nxt = values[i + 1].value if i + 1 < len(values) and isinstance(values[i + 1], ast.Constant) else ""
            quoted = text.endswith(("'", '"')) and nxt.startswith(text[-1])
            before = text[:-1] if quoted else text
            if IDENTIFIER_BEFORE.search(before):
                if quoted:
                    return None
                marker = f"IDENTIFIER(:{name})"
            elif VALUE_BEFORE.search(before):
                marker = f":{name}"
            else:
                return None   # inside a larger literal (LIKE '%{x}%') or an unknown position: no rewrite
            if quoted:
                text = before
                values = [*values[:i + 1], ast.Constant(nxt[1:]), *values[i + 2:]]
            text += marker
            if name not in names:
                names.add(name)
                args.append((name, c.seg(expr)))
            i += 1
        return text, args
