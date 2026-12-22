"""Static detection of PySpark performance anti-patterns, with code-specific fixes.

Works purely on the syntax tree: no Spark cluster, no imports of the analyzed code.
Because Python is dynamically typed, rules are heuristics keyed on method names; they are
gated to files that look like Spark code (import pyspark, or use a ``spark`` session object).

Each finding carries, where possible, a suggestion built from the analyzed source (names, columns,
arguments): either suggested code (``code``) or a before/after preview (``edits`` rendered as ``diff``).
sparkcheck only suggests; it never modifies files.
"""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass

from . import measure_cell
from .measure_block import _todo as todo
from .models import Edit, Finding, Severity
from .spark_practices import PracticesMixin
from .udf_translate import Untranslatable, placeholder, return_type, str_literal, translate_udf


@dataclass(frozen=True)
class Rule:
    code: str
    severity: Severity
    title: str
    why: str
    fix: str


RULES: dict[str, Rule] = {r.code: r for r in [
    Rule("SPK001", Severity.WARNING, "collect() brings all data to the driver",
         "Every row is serialized to the driver process; large DataFrames cause driver OOM.",
         "Aggregate or filter first, use .take(n) / .limit(n).collect(), or write results to storage."),
    Rule("SPK002", Severity.WARNING, "toPandas() on a Spark DataFrame",
         "Materializes the whole DataFrame in driver memory as pandas.",
         "Reduce data first, enable spark.sql.execution.arrow.pyspark.enabled, or use pyspark.pandas."),
    Rule("SPK003", Severity.WARNING, "Row-at-a-time Python UDF",
         "Python UDFs serialize every row to a Python worker and are opaque to the Catalyst optimizer.",
         "Prefer built-ins in pyspark.sql.functions; otherwise use a vectorized @pandas_udf."),
    Rule("SPK004", Severity.WARNING, "withColumn() inside a loop",
         "Each call adds a projection to the logical plan; long loops make analysis/planning very slow.",
         "Build the expressions in a dict and apply them once with df.withColumns({...}) (Spark 3.3+)."),
    Rule("SPK005", Severity.WARNING, "count() used to test for emptiness",
         "count() scans the full dataset just to compare with zero.",
         "Use df.isEmpty() (Spark 3.3+), which stops at the first row."),
    Rule("SPK006", Severity.INFO, "Schema inference on read",
         "inferSchema reads the data an extra time and may infer unstable types.",
         "Pass an explicit schema to the reader (a DDL string or StructType)."),
    Rule("SPK007", Severity.WARNING, "repartition(1) / coalesce(1)",
         "Forces all data through a single task: no parallelism and a likely memory bottleneck.",
         "Only do this for tiny outputs; otherwise keep parallel partitions."),
    Rule("SPK008", Severity.WARNING, "Window without partitionBy",
         "A window with no partition key moves every row into a single partition.",
         "Add Window.partitionBy(<key>) before orderBy."),
    Rule("SPK009", Severity.WARNING, "Cross join / Cartesian product",
         "Output size is rows(left) * rows(right); usually an accidental missing join condition.",
         "Add a join condition, or broadcast the small side if a cross join is truly intended."),
    Rule("SPK010", Severity.WARNING, "RDD groupByKey",
         "Shuffles every value for every key with no map-side combine.",
         "Use reduceByKey/aggregateByKey, or the DataFrame API groupBy().agg()."),
    Rule("SPK011", Severity.INFO, "Cached DataFrame never unpersisted",
         "Cached blocks occupy executor memory until evicted, pressuring later stages.",
         "Call .unpersist() once the cached DataFrame is no longer needed."),
    Rule("SPK012", Severity.INFO, "DataFrame recomputed by multiple actions",
         "Without caching, every action re-runs the full lineage (re-reads sources, re-shuffles).",
         "If the DataFrame is reused and expensive, .cache() it before the first action."),
    Rule("SPK013", Severity.INFO, "Global sort right before write",
         "orderBy/sort triggers a full shuffle; output order is rarely needed.",
         "Drop the sort, or use sortWithinPartitions() if per-file order is enough."),
    Rule("SPK014", Severity.INFO, "Python lambdas over df.rdd",
         "Converting to RDD and mapping in Python leaves the optimized engine and serializes each row.",
         "Express the transformation with DataFrame functions."),
    # -- memory / OOM ---------------------------------------------------------
    Rule("SPK015", Severity.WARNING, "Unbounded collect_list / collect_set",
         "All values of a group are gathered into one array inside one task; a large or skewed group "
         "exceeds executor memory (java.lang.OutOfMemoryError, or 'Container killed by YARN for exceeding memory limits').",
         "Aggregate to a bounded value (count, sum, max_by), keep only the top N rows per group with a window, "
         "or keep the rows unaggregated."),
    Rule("SPK016", Severity.WARNING, "Broadcasting data collected to the driver",
         "The data is first pulled into driver memory, then a full copy is sent to every executor: "
         "driver and executor OOM as the data grows.",
         "Keep it as a DataFrame and join; add F.broadcast() only if it is small (tens of MB)."),
    Rule("SPK017", Severity.WARNING, "DataFrame grown by union/join inside a loop",
         "Every iteration nests the previous query plan inside a new one. The plan and its analysis grow "
         "each time: slow jobs, then driver OutOfMemoryError or StackOverflowError.",
         "Read all inputs in one call (spark.read.parquet(*paths)) or, for iterative logic, cut the lineage "
         "every few iterations with .localCheckpoint() (or .checkpoint())."),
    Rule("SPK018", Severity.WARNING, "Memory setting that causes or hides OOM",
         "Some settings remove a safety limit, make Spark build huge in-memory structures, "
         "or silently do nothing when set at runtime.",
         "Keep Spark's safety limits and set memory sizes where they take effect (spark-submit --conf, "
         "cluster config, or the builder before the first session starts)."),
    Rule("SPK019", Severity.INFO, "Whole group loaded into one Python worker",
         "applyInPandas / groupBy().apply() turns each group into a single pandas DataFrame in one Python "
         "process (outside the JVM heap); one large or skewed group exceeds its memory.",
         "Prefer groupBy().agg() with built-ins; otherwise check group sizes, split big groups with a finer key, "
         "and size spark.executor.memoryOverhead / spark.executor.pyspark.memory."),
    Rule("SPK020", Severity.INFO, "persist(StorageLevel.MEMORY_ONLY)",
         "Partitions that don't fit in memory are dropped and recomputed on every use, adding memory "
         "pressure and repeated work.",
         "Use StorageLevel.MEMORY_AND_DISK (what DataFrame.cache() uses) so overflow spills to disk."),
    # -- techniques from High Performance Spark (2nd ed.) -------------------------------------
    Rule("SPK021", Severity.WARNING, "Join condition without an equality",
         "With no `a.key == b.key` part (only a UDF, range or regex), Spark can't hash or sort both sides by key; "
         "it falls back to a nested-loop or cartesian join that compares every row with every row.",
         "Add an equality on a shared key (or a bucket such as the date) and keep your condition as an extra filter."),
    Rule("SPK022", Severity.INFO, "Aggregation right after a join on the same key",
         "The join shuffles every row before the aggregation shrinks them; joins are among the most expensive "
         "operations, so shrink the data first.",
         "Aggregate the side the aggregates come from, then join the smaller result."),
    Rule("SPK023", Severity.WARNING, "Whole partition loaded into memory",
         "Turning the partition iterator into a list (list(), sorted(), a list comprehension, append in a loop) "
         "holds the entire partition in memory at once and stops Spark from spilling.",
         "Process one record (or one Arrow batch) at a time and yield results: an iterator-to-iterator function."),
    Rule("SPK024", Severity.WARNING, "Expensive setup for every record",
         "Connections, clients and models created inside a UDF, map or foreach are rebuilt for every row.",
         "Create them once per partition (mapPartitions / foreachPartition) or once per task with an "
         "Iterator[pd.Series] pandas UDF."),
    Rule("SPK025", Severity.WARNING, "Key aggregation that builds a growing list",
         "reduceByKey / aggregateByKey / combineByKey are only safer than groupByKey when the combined value stays "
         "small. Appending to a list keeps every value of a key in one task: the same OOM as groupByKey.",
         "Reduce to a fixed-size value (count, sum, max, top N), or keep the values unaggregated."),
    Rule("SPK026", Severity.INFO, "SQL built with string formatting",
         "Values pasted into SQL text break on quotes, allow SQL injection, and make every query text different.",
         "Use parameter markers: spark.sql(\"... WHERE id = :id\", args={\"id\": value}) (Spark 3.4+); "
         "table names through IDENTIFIER(:name) (Spark 3.5+)."),
]}

# collect_list-like aggregates that keep every value of a group
UNBOUNDED_AGGS = {"collect_list", "collect_set", "array_agg"}
DRIVER_MATERIALIZERS = {"collect", "collectAsMap", "toPandas", "take", "toLocalIterator"}
GROW_METHODS = {"union", "unionAll", "unionByName", "join"}
GiB = 1024 ** 3
_SIZE_UNITS = {"": 1, "b": 1, "k": 1024, "kb": 1024, "m": 1024 ** 2, "mb": 1024 ** 2,
               "g": GiB, "gb": GiB, "t": 1024 ** 4, "tb": 1024 ** 4}
# Core settings fixed when the JVM starts; spark.conf.set() rejects or ignores them.
STARTUP_ONLY_CONFS = {"spark.driver.memory", "spark.executor.memory", "spark.executor.memoryOverhead",
                      "spark.driver.memoryOverhead", "spark.executor.cores", "spark.executor.instances",
                      "spark.driver.maxResultSize", "spark.memory.fraction", "spark.executor.pyspark.memory",
                      "spark.memory.offHeap.size", "spark.memory.offHeap.enabled"}


def parse_size(value: object) -> int | None:
    """Spark byte sizes: 10485760, "10485760", "10m", "1g", "2gb" -> bytes; None if unknown."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        m = re.fullmatch(r"\s*(-?\d+)\s*([a-zA-Z]*)\s*", value)
        if m and m.group(2).lower() in _SIZE_UNITS:
            return int(m.group(1)) * _SIZE_UNITS[m.group(2).lower()]
    return None


def _const(node: ast.AST) -> object:
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub) and isinstance(node.operand, ast.Constant) \
            and type(node.operand.value) is int:
        return -node.operand.value
    return None


def config_problem(key: str, value: object, runtime: bool) -> tuple[str, str | None, str] | None:
    """(detail, suggested value or None, comment) for a risky Spark setting, or None if it looks fine."""
    text = str(value).strip().lower() if value is not None else None
    if runtime and key in STARTUP_ONLY_CONFS:
        return (f"{key} can't be changed with spark.conf.set() once the session runs "
                f"(Spark 3+ raises CANNOT_MODIFY_CONFIG: 'Cannot modify the value of the Spark config'; Spark 2 ignored it)",
                None, f"spark-submit --conf {key}=<value>, or the cluster / notebook compute settings")
    if key == "spark.driver.maxResultSize" and text in {"0", "0b", "0k", "0m", "0g"}:
        return ("maxResultSize=0 removes the limit, so an oversized collect() kills the driver instead of failing fast",
                "4g", "keep a limit (default 1g) and collect less")
    if key in {"spark.sql.autoBroadcastJoinThreshold", "spark.sql.adaptive.autoBroadcastJoinThreshold"}:
        size = parse_size(value)
        if size is not None and size > GiB:
            return (f"broadcasting tables up to {value} builds them on the driver and copies them to every executor",
                    "100m", "default 10m; broadcast specific small tables with F.broadcast()")
    if key in {"spark.sql.adaptive.enabled", "spark.sql.adaptive.skewJoin.enabled"} and text == "false":
        return (f"{key}=false turns off adaptive execution, which splits skewed join partitions that otherwise OOM",
                "true", "the default since Spark 3.2")
    if key == "spark.sql.execution.arrow.maxRecordsPerBatch":
        n = parse_size(value)
        if n is not None and n > 100_000:
            return (f"{value} rows per Arrow batch must fit in Python worker memory at once",
                    "10000", "the default")
    if key == "spark.sql.shuffle.partitions":
        n = parse_size(value)
        if n is not None and 0 < n <= 8:
            return (f"only {n} shuffle partitions: each holds 1/{n} of the data after a join or groupBy "
                    "(fine only for small data)",
                    "200", "the default; adaptive execution merges small partitions automatically")
    return None


def conf_trial(key: str, old: object, new: str | None) -> dict:
    if new is None or not key.startswith("spark.sql."):
        return {"reason": "This setting is fixed when Spark starts, so both values can't be compared in one session."}
    return {"before_conf": {key: str(old).lower() if isinstance(old, bool) else str(old)}, "after_conf": {key: new},
            "workload": "a DataFrame from your notebook that joins or aggregates, for example the final result"}


ACTIONS = {"count", "collect", "show", "take", "first", "toPandas", "foreach", "foreachPartition", "toLocalIterator"}
WRITE_TERMINALS = {"save", "saveAsTable", "insertInto", "parquet", "csv", "json", "orc", "text", "jdbc", "start", "toTable"}
CACHE_METHODS = {"cache", "persist", "checkpoint", "localCheckpoint"}
SCOPE_NODES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)
SIMPLE_EXPR = (ast.Name, ast.Call, ast.Attribute, ast.Subscript, ast.Constant)

# count() <op> k  ->  is the DataFrame empty?   (True = empty, False = not empty)
_EMPTY_LEFT = {(ast.Gt, 0): False, (ast.NotEq, 0): False, (ast.GtE, 1): False,
               (ast.Eq, 0): True, (ast.Lt, 1): True, (ast.LtE, 0): True}
_EMPTY_RIGHT = {(ast.Lt, 0): False, (ast.NotEq, 0): False, (ast.LtE, 1): False,
                (ast.Eq, 0): True, (ast.Gt, 1): True, (ast.GtE, 0): True}


def call_chain(node: ast.AST) -> tuple[ast.AST, list[str]]:
    """``df.filter(x).groupBy(y).count()`` -> (Name('df'), ['filter', 'groupBy', 'count'])."""
    names: list[str] = []
    cur = node
    while True:
        if isinstance(cur, ast.Call):
            cur = cur.func
        elif isinstance(cur, ast.Attribute):
            names.append(cur.attr)
            cur = cur.value
        elif isinstance(cur, ast.Subscript):
            cur = cur.value
        else:
            break
    names.reverse()
    return cur, names


def _inner_calls(node: ast.Call) -> list[ast.Call]:
    out = []
    cur: ast.AST = node.func
    while True:
        if isinstance(cur, ast.Call):
            out.append(cur)
            cur = cur.func
        elif isinstance(cur, (ast.Attribute, ast.Subscript)):
            cur = cur.value
        else:
            return out


def _method(node: ast.Call) -> str | None:
    if isinstance(node.func, ast.Attribute):
        return node.func.attr
    if isinstance(node.func, ast.Name):
        return node.func.id
    return None


def _truthy_option(node: ast.AST) -> bool:
    if isinstance(node, ast.Constant):
        v = node.value
        return v is True or (isinstance(v, str) and v.lower() == "true")
    return False


def looks_like_spark(tree: ast.AST) -> bool:
    for n in ast.walk(tree):
        if isinstance(n, ast.Import) and any(a.name.split(".")[0] == "pyspark" for a in n.names):
            return True
        if isinstance(n, ast.ImportFrom) and n.module and n.module.split(".")[0] == "pyspark":
            return True
        # Databricks notebooks: `spark` is a pre-defined global
        if (isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name) and n.value.id == "spark"
                and n.attr in {"read", "readStream", "sql", "table", "createDataFrame", "range", "sparkContext", "udf"}):
            return True
    return False


def functions_alias(tree: ast.AST) -> str | None:
    """Name under which pyspark.sql.functions is imported (``F``), or None."""
    for n in ast.walk(tree):
        if isinstance(n, ast.ImportFrom) and n.module == "pyspark.sql":
            for a in n.names:
                if a.name == "functions":
                    return a.asname or "functions"
        if isinstance(n, ast.Import):
            for a in n.names:
                if a.name == "pyspark.sql.functions":
                    return a.asname or a.name
    return None


def _dominant_quote(tree: ast.AST, source: str) -> str:
    double = single = 0
    for n in ast.walk(tree):
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and hasattr(n, "end_col_offset"):
            seg = ast.get_source_segment(source, n) or ""
            body = seg.lstrip("rbuRBU")
            if body.startswith('"'):
                double += 1
            elif body.startswith("'"):
                single += 1
    return '"' if double > single else "'"


# ----------------------------------------------------------------------------------------
# Source context: segments, parents, edit builders
# ----------------------------------------------------------------------------------------

class Ctx:
    def __init__(self, tree: ast.Module, source: str, path: str):
        self.tree = tree
        self.source = source
        self.path = path
        self.lines = source.splitlines(keepends=True)
        self.nl = "\r\n" if "\r\n" in source else "\n"
        self.parents: dict[ast.AST, ast.AST] = {}
        for p in ast.walk(tree):
            for c in ast.iter_child_nodes(p):
                self.parents[c] = p
        alias = functions_alias(tree)
        self.F = alias or "F"
        self.has_F = alias is not None
        self.quote = _dominant_quote(tree, source)

    def lit(self, value: str) -> str:
        return str_literal(value, self.quote)

    def seg(self, node: ast.AST) -> str:
        s = ast.get_source_segment(self.source, node)
        return s if s is not None else ast.unparse(node)

    def stmt_of(self, node: ast.AST) -> ast.stmt | None:
        while node is not None and not isinstance(node, ast.stmt):
            node = self.parents.get(node)
        return node

    def indent(self, line: int) -> str:
        text = self.lines[line - 1] if 0 < line <= len(self.lines) else ""
        return re.match(r"[ \t]*", text).group(0)

    @staticmethod
    def replace(node: ast.AST, text: str) -> Edit:
        return Edit(node.lineno, node.col_offset, node.end_lineno, node.end_col_offset, text)

    def insert_before(self, stmt: ast.stmt, text: str) -> Edit:
        return Edit(stmt.lineno, 0, stmt.lineno, 0, self.indent(stmt.lineno) + text + self.nl)

    def insert_after(self, stmt: ast.stmt, text: str) -> Edit:
        line = stmt.end_lineno + 1
        return Edit(line, 0, line, 0, self.indent(stmt.lineno) + text + self.nl)

    def rename_method(self, call: ast.Call, new: str) -> Edit | None:
        """`recv.old(args)` -> `recv.new(args)`, keeping the original formatting."""
        if not isinstance(call.func, ast.Attribute):
            return None
        whole, recv = self.seg(call), self.seg(call.func.value)
        if not whole.startswith(recv):
            return None
        rest = whole[len(recv):]
        i = rest.find(call.func.attr)
        if i < 0:
            return None
        return self.replace(call, recv + rest[:i] + new + rest[i + len(call.func.attr):])

    def import_functions_edit(self) -> Edit | None:
        """Insert `from pyspark.sql import functions as F` after the last top-level import, if missing."""
        if self.has_F:
            return None
        last = None
        for s in self.tree.body:
            if isinstance(s, (ast.Import, ast.ImportFrom)):
                last = s
            elif last is not None or not (isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant)):
                break
        text = "from pyspark.sql import functions as F"
        if last is None:
            return Edit(1, 0, 1, 0, text + self.nl)
        return self.insert_after(last, text)

    def paren(self, node: ast.AST) -> str:
        s = self.seg(node)
        return s if isinstance(node, SIMPLE_EXPR) else f"({s})"


# ----------------------------------------------------------------------------------------
# Expression-level rules
# ----------------------------------------------------------------------------------------

class _SparkVisitor(PracticesMixin, ast.NodeVisitor):
    def __init__(self, ctx: Ctx):
        self.ctx = ctx
        self.path = ctx.path
        self.findings: list[Finding] = []
        self.loop_depth = 0
        self._inner: set[int] = set()
        self._reported: set[int] = set()
        self._udfs = _collect_udfs(ctx)
        self._driver_values: dict[str, ast.AST] = {}
        self._window_specs: dict[str, ast.AST] = {
            n.targets[0].id: n.value for n in ast.walk(ctx.tree)
            if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name)
            and isinstance(call_chain(n.value)[0], ast.Name) and call_chain(n.value)[0].id == "Window"}
        self._loops: list[ast.AST] = []
        self._functions: dict[str, ast.AST] = {
            n.name: n for n in ast.walk(ctx.tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
        self._setup_reported: set[int] = set()

    def add(self, code: str, node: ast.AST, detail: str = "", *, snippet: str = "",
            edits: list[Edit] | None = None, note: str = "", measure: dict | None = None,
            trial: dict | None = None) -> None:
        rule = RULES[code]
        msg = rule.title + (f": {detail}" if detail else "")
        edits = [e for e in (edits or []) if e is not None]
        advice = f"{rule.fix} Note: {note}" if note else rule.fix
        self.findings.append(Finding(code, rule.severity, self.path, getattr(node, "lineno", 1),
                                     getattr(node, "col_offset", 0), msg, advice, code=snippet,
                                     edits=edits, measure=measure, trial=trial or {}))

    def _assigned_name(self, node: ast.AST) -> str | None:
        stmt = self.ctx.stmt_of(node)
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name) \
                and stmt.value is node:
            return stmt.targets[0].id
        return None

    # -- loops ---------------------------------------------------------------
    def _loop(self, node: ast.AST) -> None:
        self.loop_depth += 1
        self._loops.append(node)
        self.generic_visit(node)
        self._loops.pop()
        self.loop_depth -= 1

    def _short_loop(self) -> bool:
        """Innermost loop runs over a literal of at most 5 items, or range(n) with n <= 5."""
        loop = self._loops[-1] if self._loops else None
        it = getattr(loop, "iter", None)
        if isinstance(it, (ast.List, ast.Tuple, ast.Set)):
            return len(it.elts) <= 5
        if isinstance(it, ast.Call) and _method(it) == "range" and it.args and all(
                isinstance(_const(a), int) for a in it.args):
            return len(range(*[_const(a) for a in it.args])) <= 5
        return False

    def visit_For(self, node: ast.For) -> None:
        it = node.iter
        if isinstance(it, ast.Call) and _method(it) == "collect" and isinstance(it.func, ast.Attribute) and not it.args:
            self._reported.add(id(it))
            recv = self.ctx.seg(it.func.value)
            self.add("SPK001", it, "looping over collect() processes every row on the driver",
                     snippet=(f"# best: push the per-row work into Spark (select/withColumn/foreachPartition)\n"
                              f"# otherwise stream one partition at a time instead of materializing everything:\n"
                              f"for {self.ctx.seg(node.target)} in {recv}.toLocalIterator():"),
                     edits=[self.ctx.rename_method(it, "toLocalIterator")])
        self._with_column_loop(node)
        self._loop(node)

    visit_AsyncFor = visit_For

    def _with_column_loop(self, loop: ast.For) -> None:
        """for c in cols: df = df.withColumn(name, expr)  ->  df = df.withColumns({name: expr for c in cols})"""
        if len(loop.body) != 1 or loop.orelse:
            return
        s = loop.body[0]
        if not (isinstance(s, ast.Assign) and len(s.targets) == 1 and isinstance(s.targets[0], ast.Name)):
            return
        v = s.value
        if not (isinstance(v, ast.Call) and isinstance(v.func, ast.Attribute) and v.func.attr == "withColumn"
                and isinstance(v.func.value, ast.Name) and v.func.value.id == s.targets[0].id
                and len(v.args) == 2 and not v.keywords):
            return
        c = self.ctx
        df = s.targets[0].id
        new = (f"{df} = {df}.withColumns({{{c.seg(v.args[0])}: {c.seg(v.args[1])} "
               f"for {c.seg(loop.target)} in {c.seg(loop.iter)}}})")
        self._reported.add(id(v))
        self.add("SPK004", v, f"{df} gets one projection per iteration",
                 snippet=f"# Spark 3.3+: one projection for all columns\n{new}",
                 edits=[c.replace(loop, new)])

    # -- emptiness checks -----------------------------------------------------
    @staticmethod
    def _is_count_call(n: ast.AST) -> bool:
        return (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "count"
                and not n.args and not n.keywords)

    def _empty_fix(self, node: ast.AST, count_call: ast.Call, empty: bool) -> None:
        recv = self.ctx.seg(count_call.func.value)
        new = f"{recv}.isEmpty()" if empty else f"not {recv}.isEmpty()"
        parent = self.ctx.parents.get(node)
        if not empty and isinstance(parent, (ast.BinOp, ast.Compare, ast.Attribute, ast.Subscript, ast.Call)):
            new = f"({new})"
        self.add("SPK005", node, snippet=new, edits=[self.ctx.replace(node, new)],
                 measure=measure_cell.from_text(self.ctx, node, new))

    def visit_Compare(self, node: ast.Compare) -> None:
        if len(node.ops) == 1:
            left, right, op = node.left, node.comparators[0], type(node.ops[0])
            const = lambda n: n.value if isinstance(n, ast.Constant) and type(n.value) is int else None  # noqa: E731
            if self._is_count_call(left) and (op, const(right)) in _EMPTY_LEFT:
                self._empty_fix(node, left, _EMPTY_LEFT[(op, const(right))])
            elif self._is_count_call(right) and (op, const(left)) in _EMPTY_RIGHT:
                self._empty_fix(node, right, _EMPTY_RIGHT[(op, const(left))])
        self.generic_visit(node)

    def _check_truthiness(self, test: ast.AST) -> None:
        if isinstance(test, ast.UnaryOp) and isinstance(test.op, ast.Not) and self._is_count_call(test.operand):
            self._empty_fix(test, test.operand, True)
        elif self._is_count_call(test):
            self._empty_fix(test, test, False)

    def visit_If(self, node: ast.If) -> None:
        self._check_truthiness(node.test)
        self.generic_visit(node)

    def visit_While(self, node: ast.While) -> None:
        self._check_truthiness(node.test)
        self._loop(node)

    # -- UDFs -----------------------------------------------------------------
    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        for dec in node.decorator_list:
            target = dec.func if isinstance(dec, ast.Call) else dec
            name = target.attr if isinstance(target, ast.Attribute) else getattr(target, "id", None)
            if name == "udf":
                self._udf_finding(dec, node.name)
            if name in {"udf", "pandas_udf"} and not self._iterator_udf(node):
                self._report_setup(node, name)
        self.generic_visit(node)

    @staticmethod
    def _iterator_udf(fn: ast.FunctionDef) -> bool:
        """pandas UDFs taking Iterator[...] already run their setup once per task."""
        ann = fn.args.args[0].annotation if fn.args.args else None
        return ann is not None and "Iterator" in ast.unparse(ann)

    visit_AsyncFunctionDef = visit_FunctionDef

    def _udf_finding(self, node: ast.AST, name: str | None, detail: str = "") -> None:
        self._reported.add(id(node))
        info = self._udfs.get(name) if name else None
        if info is None or info.template is None:
            why = f" ({info.reason})" if info and info.reason else ""
            self.add("SPK003", node, detail or (f"{name}()" if name else ""),
                     snippet=(f"# no direct built-in translation{why}; vectorize instead:\n"
                              f"@pandas_udf(\"string\")\ndef {name or 'f'}(s: pd.Series) -> pd.Series:\n"
                              f"    return s.map(...)  # runs on whole Arrow batches"))
            return
        c = self.ctx
        lines, edits = [], []
        for call in info.calls:
            new = info.render([self._as_column(a) for a in call.args])
            lines.append(f"{c.seg(call)}\n  -> {new}")
            edits.append(c.replace(call, new))
        if not info.calls:
            generic = info.render([f"{c.F}.col(\"<{p}>\")" for p in info.params])
            lines.append(f"{name}(...) -> {generic}")
        if edits:
            edits.append(c.import_functions_edit())
        cells = (measure_cell.from_edits(c, measure_cell.dataframe_expr(c, call), edits) for call in info.calls)
        self.add("SPK003", node, f"{name}() can be replaced by built-in functions", note="; ".join(info.notes),
                 snippet="\n".join(lines), edits=edits, measure=next((m for m in cells if m), None))

    def _as_column(self, arg: ast.AST) -> str:
        if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
            return f"{self.ctx.F}.col({self.ctx.lit(arg.value)})"
        return self.ctx.paren(arg)

    # -- calls ----------------------------------------------------------------
    def visit_Call(self, node: ast.Call) -> None:  # noqa: C901 - one branch per rule
        c = self.ctx
        name = _method(node)
        is_method = isinstance(node.func, ast.Attribute)
        outermost = id(node) not in self._inner
        if outermost:
            self._inner.update(id(x) for x in _inner_calls(node))
        root, chain = call_chain(node)
        recv = c.seg(node.func.value) if is_method else ""

        if id(node) in self._reported:
            pass
        elif name == "collect" and is_method and not node.args:
            target = self._assigned_name(node) or "rows"
            self.add("SPK001", node, snippet=(f"{target} = {recv}.limit(1000).collect()   # or {recv}.take(1000)\n"
                                              f"# or keep it distributed: {recv}.write.parquet(...)"),
                     trial={"edits": [c.replace(node, f"{recv}.limit(1000).collect()")],
                            "changes": "it returns at most 1,000 rows"})
        elif name == "collectAsMap" and is_method and not node.args:
            self.add("SPK001", node, "collectAsMap() builds a dict of every pair on the driver", snippet=(
                "# keep the lookup distributed: turn both sides into DataFrames and join them\n"
                f"lookup = {recv}.toDF([\"key\", \"value\"])\n"
                "result = other_df.join(lookup, \"key\", \"left\")"))
        elif name == "toPandas" and is_method:
            target = self._assigned_name(node) or "pdf"
            self.add("SPK002", node, snippet=(
                'spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")  # 10-100x faster transfer\n'
                f"{target} = {recv}.limit(100_000).toPandas()   # or aggregate before converting"),
                     trial={"edits": [c.replace(node, f"{recv}.limit(100_000).toPandas()")],
                            "after_conf": {"spark.sql.execution.arrow.pyspark.enabled": "true"},
                            "changes": "it returns at most 100,000 rows"})
        elif name == "udf":
            assigned = self._assigned_name(node)
            self._udf_finding(node, assigned, "" if assigned else "udf(...)")
        elif name == "register" and is_method and isinstance(node.func.value, ast.Attribute) and node.func.value.attr == "udf":
            self.add("SPK003", node, "spark.udf.register",
                     snippet="# SQL users: replace the UDF call with built-in SQL functions (upper, trim, regexp_replace...)")
        elif name == "withColumn" and is_method and self.loop_depth > 0:
            self.add("SPK004", node, snippet=(
                "exprs = {}\n# inside the loop:  exprs[<name>] = <expr>\n"
                f"{recv} = {recv}.withColumns(exprs)   # once, after the loop (Spark 3.3+)"))
        elif name in {"repartition", "coalesce"} and is_method and len(node.args) == 1 and not node.keywords \
                and isinstance(node.args[0], ast.Constant) and node.args[0].value == 1 and type(node.args[0].value) is int:
            self.add("SPK007", node, f"{name}(1)", snippet=(
                f"{recv}   # drop .{name}(1); to limit file count use .coalesce(<n>) "
                'or .option("maxRecordsPerFile", 1_000_000)'),
                     trial={"edits": [c.replace(node, recv)]})
        elif name == "crossJoin" and is_method and node.args:
            right = c.seg(node.args[0])
            self.add("SPK009", node, snippet=(f"{recv}.join({right}, on=<join condition>, how=\"inner\")\n"
                                              f"# if a cross join is intended and {right} is small:\n"
                                              f"{recv}.crossJoin({c.F}.broadcast({right}))"),
                     trial={"edits": [c.replace(node, f"{recv}.join({right}, on={todo('the join key or condition')})")],
                            "changes": "it returns only matching rows instead of every combination"})
        elif name == "join" and is_method:
            how = next((k.value for k in node.keywords if k.arg == "how"), node.args[2] if len(node.args) > 2 else None)
            if isinstance(how, ast.Constant) and isinstance(how.value, str) and how.value.lower() == "cross":
                self.add("SPK009", node, 'join(how="cross")')
        elif name == "groupByKey" and is_method:
            self._group_by_key(node, recv)

        # schema inference: spark.read.csv(path, inferSchema=True) / .option("inferSchema", "true")
        for kw in node.keywords:
            if kw.arg == "inferSchema" and _truthy_option(kw.value):
                self.add("SPK006", node, snippet=self._schema_snippet(node), trial=self._schema_trial(node, kw))
        if name == "option" and len(node.args) == 2 and isinstance(node.args[0], ast.Constant) \
                and node.args[0].value == "inferSchema" and _truthy_option(node.args[1]):
            self.add("SPK006", node, snippet=self._schema_snippet(node), trial=self._schema_trial(node, None))

        if id(node) not in self._reported:
            self._memory_rules(node, name, is_method, recv, chain)
        self._practice_rules(node, name, is_method, recv, chain)   # separate rules: always checked
        if outermost:
            self._chain_rules(node, root, chain)
        self.generic_visit(node)

    # -- memory / OOM -----------------------------------------------------------
    def _memory_rules(self, node: ast.Call, name: str | None, is_method: bool, recv: str, chain: list[str]) -> None:
        c = self.ctx
        if name in UNBOUNDED_AGGS and node.args and not self._over_bounded_frame(node) \
                and not self._capped_per_group(node):
            self._unbounded_agg(node, name)
        elif name == "broadcast" and is_method and node.args and self._broadcasts_driver_data(node):
            arg = node.args[0]
            src = self._collected_source(arg)
            self.add("SPK016", node, f"{c.seg(arg)} is collected, then copied to every executor", snippet=(
                f"small = {c.seg(src) if src is not None else '<the DataFrame you collected>'}"
                f"   # keep the DataFrame instead of collecting it\n"
                f"result = big_df.join({c.F}.broadcast(small), on=\"<key>\")   # broadcast only if small"))
        elif name in {"set", "config"} and is_method and len(node.args) == 2 and not node.keywords:
            key = node.args[0].value if isinstance(node.args[0], ast.Constant) else None
            if isinstance(key, str):
                runtime = name == "set" and "conf" in chain and "SparkConf" not in chain
                problem = config_problem(key, _const(node.args[1]), runtime)
                if problem:
                    detail, value, comment = problem
                    prefix = recv if name == "set" else ""   # builder chains: show just the .config(...) call
                    snippet = (f"# {comment}" if value is None else
                               f"{prefix}.{name}({c.lit(key)}, {c.lit(value)})   # {comment}")
                    # report at the key, so several settings in one builder chain stay separate findings
                    self.add("SPK018", node.args[0], detail, snippet=snippet,
                             trial=conf_trial(key, _const(node.args[1]), value))
        elif name == "applyInPandas" or (name == "apply" and is_method and "groupBy" in chain):
            keys = self._group_keys(node)
            check = (f"# find the biggest groups before running:\n"
                     f"{self._grouped_df(node)}.groupBy({keys or '<keys>'}).count()"
                     f".orderBy({c.F}.desc(\"count\")).show(5)")
            self.add("SPK019", node, snippet=check)
        elif name == "persist" and is_method and node.args:
            level = node.args[0]
            new = {"MEMORY_ONLY": "MEMORY_AND_DISK", "MEMORY_ONLY_2": "MEMORY_AND_DISK_2"}.get(
                getattr(level, "attr", None) or getattr(level, "id", None))
            if new:
                repl = f"{c.seg(level.value)}.{new}" if isinstance(level, ast.Attribute) else new
                self.add("SPK020", node, snippet=f"{recv}.persist({repl})", edits=[c.replace(level, repl)],
                         trial={"lines": self._later_uses(node)})

    def _over_bounded_frame(self, node: ast.Call) -> bool:
        """collect_list(x).over(w) where w = ...rowsBetween(-3, 0): at most a few values, not a risk."""
        attr = self.ctx.parents.get(node)
        over = self.ctx.parents.get(attr) if isinstance(attr, ast.Attribute) and attr.attr == "over" else None
        if not (isinstance(over, ast.Call) and over.args):
            return False
        spec = over.args[0]
        if isinstance(spec, ast.Name):
            spec = self._window_specs.get(spec.id, spec)
        for n in ast.walk(spec):
            if isinstance(n, ast.Call) and _method(n) in {"rowsBetween", "rangeBetween"} and len(n.args) == 2:
                return all(isinstance(_const(a), int) for a in n.args)  # Window.unbounded* are attributes
        return False

    def _capped_per_group(self, node: ast.Call) -> bool:
        """The grouped DataFrame already keeps the top N rows per group: row_number() ... filter/where."""
        g = self._group_call(node)
        if g is None:
            return False
        calls = [n for n in ast.walk(g.func.value) if isinstance(n, ast.Call)]
        return any(_method(n) == "row_number" for n in calls) and any(_method(n) in {"filter", "where"} for n in calls)

    def _unbounded_agg(self, node: ast.Call, name: str) -> None:
        c = self.ctx
        col = c.seg(node.args[0])
        keys = self._group_keys(node)
        df = self._grouped_df(node)
        if keys:
            snippet = (f"# if you need a count or one value per group, aggregate it directly:\n"
                       f"{c.F}.count({col}), {c.F}.countDistinct({col}), {c.F}.max_by({col}, <order col>)\n"
                       f"# if you need the values but only the first N per group, cap them with a window:\n"
                       f"w = Window.partitionBy({keys}).orderBy(<order col>)\n"
                       f"top = {df}.withColumn(\"rn\", {c.F}.row_number().over(w)).filter(\"rn <= 100\")\n"
                       f"top.groupBy({keys}).agg({c.F}.{name}({col}))   # at most 100 values per group")
        else:
            snippet = (f"# check the largest groups first; cap them (top N per group) before {name}:\n"
                       f"w = Window.partitionBy(<keys>).orderBy(<order col>)\n"
                       f"df.withColumn(\"rn\", {c.F}.row_number().over(w)).filter(\"rn <= 100\")")
        parent = c.parents.get(node)
        if isinstance(parent, ast.Call) and _method(parent) == "slice":
            snippet = (f"# slice() does not shrink the aggregation: Spark still builds the full {name} first\n"
                       + snippet)
        trial = {}
        group = self._group_call(node)
        if group is not None and keys:
            capped = (f"{df}.withColumn(\"_rn\", {c.F}.row_number().over(Window.partitionBy({keys}).orderBy({col})))"
                      f".filter(\"_rn <= 100\").drop(\"_rn\")")
            trial = {"edits": [c.replace(group.func.value, capped)], "changes": "it keeps at most 100 values per group"}
        self.add("SPK015", node, f"{name}({col})" + (f" per {keys}" if keys else ""), snippet=snippet, trial=trial)

    def _group_call(self, node: ast.AST) -> ast.Call | None:
        """The `.groupBy(...)` call feeding the aggregation / apply that contains `node`."""
        cur = node
        while cur is not None:
            if isinstance(cur, ast.Call):
                for inner in [cur, *_inner_calls(cur)]:
                    if isinstance(inner.func, ast.Attribute) and inner.func.attr in {"groupBy", "groupby"}:
                        return inner
            if isinstance(cur, ast.stmt):
                return None
            cur = self.ctx.parents.get(cur)
        return None

    def _group_keys(self, node: ast.AST) -> str:
        g = self._group_call(node)
        return ", ".join(self.ctx.seg(a) for a in g.args) if g is not None else ""

    def _grouped_df(self, node: ast.AST) -> str:
        g = self._group_call(node)
        return self.ctx.seg(g.func.value) if g is not None else "df"

    def _broadcasts_driver_data(self, node: ast.Call) -> bool:
        recv = node.func.value
        is_sc = (isinstance(recv, ast.Name) and recv.id in {"sc", "spark_context", "sparkContext"}) or \
                (isinstance(recv, ast.Attribute) and recv.attr == "sparkContext")
        if not is_sc:
            return False
        arg = node.args[0]
        if isinstance(arg, ast.Name):
            arg = self._driver_values.get(arg.id, arg)
        return any(isinstance(n, ast.Call) and _method(n) in DRIVER_MATERIALIZERS for n in ast.walk(arg))

    def _collected_source(self, arg: ast.AST) -> ast.AST | None:
        """`spark.table("t").rdd.collectAsMap()` (or a name assigned from it) -> `spark.table("t")`."""
        if isinstance(arg, ast.Name):
            arg = self._driver_values.get(arg.id, arg)
        for n in ast.walk(arg):
            if isinstance(n, ast.Call) and _method(n) in DRIVER_MATERIALIZERS and isinstance(n.func, ast.Attribute):
                src = n.func.value
                return src.value if isinstance(src, ast.Attribute) and src.attr == "rdd" else src
        return None

    def visit_Assign(self, node: ast.Assign) -> None:
        if len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            target = node.targets[0].id
            v = node.value
            if any(isinstance(n, ast.Call) and _method(n) in DRIVER_MATERIALIZERS for n in ast.walk(v)):
                self._driver_values[target] = v
            if self.loop_depth > 0 and not self._short_loop() and isinstance(v, ast.Call) and _method(v) in GROW_METHODS \
                    and isinstance(v.func, ast.Attribute):
                root, _ = call_chain(v.func.value)
                if isinstance(root, ast.Name) and root.id == target:
                    self._growing_loop(node, v, target)
        self.generic_visit(node)

    def _growing_loop(self, stmt: ast.Assign, call: ast.Call, target: str) -> None:
        c = self.ctx
        method = call.func.attr
        read_hint = ""
        if method != "join" and call.args and isinstance(call.args[0], ast.Call):
            _, inner_chain = call_chain(call.args[0])
            if "read" in inner_chain:
                fmt = inner_chain[-1]
                read_hint = (f"# each iteration reads a file: read them all in one call instead\n"
                             f"{target} = spark.read.{fmt}(*paths)   # paths = the list you loop over\n"
                             f"# otherwise:\n")
        self.add("SPK017", call, f"`{target}` gets one more .{method}() per iteration", snippet=(
            f"{read_hint}{c.seg(stmt)}\n"
            f"if <iteration number> % 10 == 0:   # cut the lineage every 10 iterations\n"
            f"    {target} = {target}.localCheckpoint()"), trial=self._checkpoint_trial(stmt, target))

    def _checkpoint_trial(self, stmt: ast.Assign, target: str) -> dict:
        """Cut the lineage every 10 iterations, with a counter of our own."""
        pad = self.ctx.indent(stmt.lineno)
        loop = self._loops[-1]
        outer = self.ctx.indent(loop.lineno)
        line = stmt.end_lineno + 1
        after = f"{pad}_step += 1\n{pad}if _step % 10 == 0:\n{pad}    {target} = {target}.localCheckpoint()\n"
        return {"edits": [Edit(loop.lineno, 0, loop.lineno, 0, f"{outer}_step = 0\n"), Edit(line, 0, line, 0, after)]}

    def _later_uses(self, node: ast.Call) -> list[int]:
        """Lines after `node` that use the DataFrame it caches."""
        stmt = self.ctx.stmt_of(node)
        root, _ = call_chain(node)
        names = {root.id} if isinstance(root, ast.Name) else set()
        if isinstance(stmt, ast.Assign):
            names = {t.id for t in stmt.targets if isinstance(t, ast.Name)}
        return [s.lineno for s in self.ctx.tree.body if s.lineno > stmt.lineno and any(_uses_name(s, n) for n in names)]

    def _schema_trial(self, node: ast.Call, kw: ast.keyword | None) -> dict:
        """Read once to learn the schema, then compare reading with and without inference."""
        c = self.ctx
        top = node
        while isinstance(c.parents.get(top), ast.Attribute) and isinstance(c.parents.get(c.parents[top]), ast.Call):
            top = c.parents[c.parents[top]]
            if _method(top) in {"csv", "json", "load", "parquet", "table"}:
                break
        if _method(top) not in {"csv", "json", "load"}:
            return {}
        if kw is not None:
            edit = Edit(kw.lineno, kw.col_offset, kw.end_lineno, kw.end_col_offset, "schema=_schema")
        else:
            edit = c.replace(node, f"{c.seg(node.func.value)}.schema(_schema)")
        return {"edits": [edit], "setup": f"_schema = ({c.seg(top)}).schema"}

    def _schema_snippet(self, node: ast.Call) -> str:
        stmt = self.ctx.stmt_of(node)
        target = stmt.targets[0].id if isinstance(stmt, ast.Assign) and isinstance(stmt.targets[0], ast.Name) else "df"
        return (f"# run once, then paste the printed DDL:  print({target}.schema.simpleString())\n"
                f'schema = "<col1> STRING, <col2> INT, ..."\n'
                f"{target} = spark.read.schema(schema)...   # and drop inferSchema")

    def _group_by_key(self, node: ast.Call, recv: str) -> None:
        """rdd.groupByKey().mapValues(sum|len|max|min) -> reduceByKey equivalents (exact)."""
        attr = self.ctx.parents.get(node)
        outer = self.ctx.parents.get(attr) if isinstance(attr, ast.Attribute) else None
        if isinstance(outer, ast.Call) and outer.func is attr and attr.attr == "mapValues" and len(outer.args) == 1 \
                and isinstance(outer.args[0], ast.Name) and outer.args[0].id in {"sum", "len", "max", "min"}:
            agg = outer.args[0].id
            new = {
                "sum": f"{recv}.reduceByKey(lambda a, b: a + b)",
                "len": f"{recv}.mapValues(lambda _: 1).reduceByKey(lambda a, b: a + b)",
                "max": f"{recv}.reduceByKey(max)",
                "min": f"{recv}.reduceByKey(min)",
            }[agg]
            self.add("SPK010", node, f"groupByKey().mapValues({agg})", snippet=new,
                     edits=[self.ctx.replace(outer, new)])
            return
        self.add("SPK010", node, snippet=(f"{recv}.reduceByKey(lambda a, b: <combine a and b>)\n"
                                          f"# or as a DataFrame: df.groupBy(<key>).agg({self.ctx.F}.sum(<col>))"))

    def _chain_rules(self, node: ast.Call, root: ast.AST, chain: list[str]) -> None:
        c = self.ctx
        if isinstance(root, ast.Name) and root.id == "Window" and chain:
            if chain[0] in {"orderBy", "rowsBetween", "rangeBetween"} and "partitionBy" not in chain:
                whole = c.seg(node)
                self.add("SPK008", node, snippet=f'Window.partitionBy("<key>"){whole[len("Window"):]}', trial={
                    "edits": [c.replace(root, f"Window.partitionBy({todo('the column to partition by')})")],
                    "changes": "the window now restarts for every key"})
        if "write" in chain or "writeTo" in chain:
            w = chain.index("write") if "write" in chain else chain.index("writeTo")
            sorts = [x for x in [node, *_inner_calls(node)] if isinstance(x, ast.Call)
                     and isinstance(x.func, ast.Attribute) and x.func.attr in {"orderBy", "sort"}]
            if any(m in {"orderBy", "sort"} for m in chain[:w]) and sorts:
                edit = c.rename_method(sorts[0], "sortWithinPartitions")
                preview = c.seg(node)
                if edit:
                    before = c.seg(sorts[0])
                    preview = preview.replace(before, edit.text, 1)
                self.add("SPK013", node, snippet=preview, edits=[edit])
        if "rdd" in chain:
            r = chain.index("rdd")
            if any(m in {"map", "flatMap", "filter", "mapPartitions", "foreach"} for m in chain[r + 1:]):
                self.add("SPK014", node, snippet=self._rdd_snippet(node))

    def _rdd_snippet(self, node: ast.Call) -> str:
        """df.rdd.map(lambda r: (r.a, r.b))  ->  df.select("a", "b")"""
        for call in [node, *_inner_calls(node)]:
            f = call.func
            if isinstance(f, ast.Attribute) and f.attr == "map" and isinstance(f.value, ast.Attribute) \
                    and f.value.attr == "rdd" and call.args and isinstance(call.args[0], ast.Lambda):
                lam = call.args[0]
                if len(lam.args.args) == 1 and isinstance(lam.body, ast.Tuple):
                    p = lam.args.args[0].arg
                    cols = []
                    for e in lam.body.elts:
                        if isinstance(e, ast.Attribute) and isinstance(e.value, ast.Name) and e.value.id == p:
                            cols.append(e.attr)
                        elif isinstance(e, ast.Subscript) and isinstance(e.value, ast.Name) and e.value.id == p \
                                and isinstance(e.slice, ast.Constant) and isinstance(e.slice.value, str):
                            cols.append(e.slice.value)
                        else:
                            cols = []
                            break
                    if cols:
                        df = self.ctx.seg(f.value.value)
                        q = self.ctx.lit
                        return (f"{df}.select({', '.join(q(x) for x in cols)})   # stays in the optimized engine;\n"
                                f"# continue with .groupBy({q(cols[0])}).agg(...) instead of RDD operations")
        return "# rewrite with DataFrame operations: select / withColumn / groupBy().agg()"


# ----------------------------------------------------------------------------------------
# UDF discovery + translation
# ----------------------------------------------------------------------------------------

@dataclass
class _UdfInfo:
    params: list[str]
    template: str | None
    notes: list[str]
    reason: str
    calls: list[ast.Call]

    def render(self, args: list[str]) -> str:
        out = self.template or ""
        for i, a in enumerate(args):
            out = out.replace(placeholder(i), a)
        return out


def _udf_type_arg(call: ast.Call | None, positional_index: int) -> ast.AST | None:
    if call is None:
        return None
    for kw in call.keywords:
        if kw.arg in {"returnType", "return_type"}:
            return kw.value
    return call.args[positional_index] if len(call.args) > positional_index else None


def _collect_udfs(ctx: Ctx) -> dict[str, _UdfInfo]:
    defs = {n.name: n for n in ast.walk(ctx.tree) if isinstance(n, ast.FunctionDef)}
    found: dict[str, tuple[ast.AST, ast.AST | None]] = {}  # name -> (function/lambda, type node)
    for fn in defs.values():
        for dec in fn.decorator_list:
            target = dec.func if isinstance(dec, ast.Call) else dec
            name = target.attr if isinstance(target, ast.Attribute) else getattr(target, "id", None)
            if name == "udf":
                found[fn.name] = (fn, _udf_type_arg(dec if isinstance(dec, ast.Call) else None, 0))
    for n in ast.walk(ctx.tree):
        if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name) \
                and isinstance(n.value, ast.Call) and _method(n.value) == "udf" and n.value.args:
            impl = n.value.args[0]
            fn = impl if isinstance(impl, ast.Lambda) else defs.get(getattr(impl, "id", ""))
            if fn is not None:
                found[n.targets[0].id] = (fn, _udf_type_arg(n.value, 1))

    infos: dict[str, _UdfInfo] = {}
    for name, (fn, type_node) in found.items():
        params = [a.arg for a in fn.args.args]
        calls = [n for n in ast.walk(ctx.tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                 and n.func.id == name and len(n.args) == len(params) and not n.keywords]
        target = return_type(type_node)
        try:
            template, notes = translate_udf(fn, ctx.F, target, ctx.quote)
            infos[name] = _UdfInfo(params, template, notes, "", calls)
        except Untranslatable as e:
            infos[name] = _UdfInfo(params, None, [], str(e), calls)
    return infos


# ----------------------------------------------------------------------------------------
# Scope-level dataflow rules (cache / recompute)
# ----------------------------------------------------------------------------------------

def _scope_walk(body: list[ast.stmt]):
    stack: list[ast.AST] = [n for n in reversed(body) if not isinstance(n, SCOPE_NODES)]
    while stack:
        n = stack.pop()
        yield n
        for child in reversed(list(ast.iter_child_nodes(n))):
            if not isinstance(child, SCOPE_NODES):
                stack.append(child)


def _scopes(tree: ast.Module):
    yield tree.body
    for n in ast.walk(tree):
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
            yield n.body


def _uses_name(stmt: ast.stmt, name: str) -> bool:
    return any(isinstance(n, ast.Name) and n.id == name for n in _scope_walk([stmt]))


def _top_stmt(body: list[ast.stmt], node: ast.AST, ctx: Ctx) -> ast.stmt | None:
    """The statement of `body` (this scope's top level) that contains node."""
    ids = {id(s) for s in body}
    cur = node
    while cur is not None and id(cur) not in ids:
        cur = ctx.parents.get(cur)
    return cur


def _scope_rules(body: list[ast.stmt], ctx: Ctx) -> list[Finding]:
    findings: list[Finding] = []
    cached: dict[str, ast.AST] = {}
    unpersisted: set[str] = set()
    actions: dict[str, list[ast.Call]] = {}
    assigns: dict[str, list[ast.Assign]] = {}
    seen_inner: set[int] = set()
    bare_calls: set[int] = set()  # calls that are whole statements, e.g. `df.cache()`

    for n in _scope_walk(body):
        if isinstance(n, ast.Expr) and isinstance(n.value, ast.Call):
            bare_calls.add(id(n.value))
        if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name):
            assigns.setdefault(n.targets[0].id, []).append(n)
        if isinstance(n, ast.Assign) and isinstance(n.value, ast.Call):
            _, chain = call_chain(n.value)
            if any(m in CACHE_METHODS for m in chain):
                for t in n.targets:
                    if isinstance(t, ast.Name):
                        cached.setdefault(t.id, n)
        if not isinstance(n, ast.Call) or id(n) in seen_inner:
            continue
        seen_inner.update(id(c) for c in _inner_calls(n))
        root, chain = call_chain(n)
        if not isinstance(root, ast.Name) or not chain:
            continue
        if chain[-1] in CACHE_METHODS and len(chain) == 1 and id(n) in bare_calls:
            cached.setdefault(root.id, n)
        if "unpersist" in chain:
            unpersisted.add(root.id)
        is_action = (chain[-1] in ACTIONS and not (chain[-1] == "count" and n.args)) or (
            "write" in chain and chain[-1] in WRITE_TERMINALS)
        if is_action and not any(m in CACHE_METHODS for m in chain):
            actions.setdefault(root.id, []).append(n)

    r11, r12 = RULES["SPK011"], RULES["SPK012"]
    for name, node in cached.items():
        if name in unpersisted:
            continue
        users = [s for s in body if _uses_name(s, name)]
        last = users[-1] if users else None
        escapes = any(isinstance(n, ast.Return) and n.value is not None and _uses_name(n, name)
                      for s in body for n in _scope_walk([s]))
        edits = [] if escapes or last is None else [ctx.insert_after(last, f"{name}.unpersist()")]
        snippet = (f"{name}.unpersist()   # after line {last.end_lineno}, the last use of `{name}`" if last and not escapes
                   else f"# `{name}` is returned: unpersist it in the caller once it is no longer needed")
        findings.append(Finding("SPK011", r11.severity, ctx.path, node.lineno, node.col_offset,
                                f"{r11.title}: `{name}`", r11.fix, code=snippet, edits=edits,
                                trial={"lines": [s.lineno for s in users]}))

    for name, calls in actions.items():
        if len(calls) < 2 or name in cached or name == "spark":
            continue
        lines = [c.lineno for c in calls]
        first_line = calls[0].lineno
        prior = [a for a in assigns.get(name, []) if a.lineno < first_line]
        edits, snippet = [], f"{name}.cache()   # before line {first_line}"
        if prior and isinstance(prior[-1].value, ast.Call) and _top_stmt(body, prior[-1], ctx) is prior[-1]:
            v = prior[-1].value
            edits = [Edit(v.end_lineno, v.end_col_offset, v.end_lineno, v.end_col_offset, ".cache()")]
            snippet = f"{ctx.seg(prior[-1])}.cache()"
        else:
            first_stmt = _top_stmt(body, calls[0], ctx)
            if first_stmt is not None:
                edits = [ctx.insert_before(first_stmt, f"{name}.cache()")]
        findings.append(Finding("SPK012", r12.severity, ctx.path, lines[1], 0,
                                f"{r12.title}: `{name}` has {len(lines)} actions (lines {', '.join(map(str, lines))})",
                                r12.fix, code=snippet, edits=edits,
                                trial={"lines": [*([prior[-1].lineno] if prior else []), *lines]}))
    return findings


def analyze_spark(tree: ast.Module, path: str, source: str = "") -> list[Finding]:
    ctx = Ctx(tree, source or ast.unparse(tree), path)
    v = _SparkVisitor(ctx)
    v.visit(tree)
    findings = v.findings
    for body in _scopes(tree):
        findings.extend(_scope_rules(body, ctx))
    # de-duplicate (method chains can report the same rule on one line twice); prefer the fixable one
    seen: set[tuple[str, int]] = set()
    unique = []
    for f in sorted(findings, key=lambda f: (f.line, f.rule, not f.edits, f.col)):
        if (f.rule, f.line) not in seen:
            seen.add((f.rule, f.line))
            unique.append(f)
    unique.sort(key=lambda f: (f.line, f.col, f.rule))
    return unique
