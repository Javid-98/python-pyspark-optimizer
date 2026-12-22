"""Measure a suggestion on your own data, inside your own Spark session.

    from sparkcheck import measure
    measure(before=lambda: slow_df(), after=lambda: fast_df(), rule="SPK022")

Unlike the rest of sparkcheck this *runs* the code it is given, so it lives apart from the analyzer and is
only imported when used. It compares the two results, times both versions in alternating order, reads
Spark's own shuffle/spill figures when the platform exposes them, and returns a result card.

Nothing is written to storage (DataFrames go to Spark's "noop" sink) and nothing is sent anywhere. The
running "not confirmed" share is kept in memory and ends with the Python session.
"""

from __future__ import annotations

import contextlib
import copy
import html
import io
import math
import re
import statistics
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable

# Rules whose point is safety, not speed: "same speed" is not a false positive for them.
SAFETY_RULES = {"SPK026"}
# Rules that protect against running out of memory as data grows. "Same speed today" is no false positive for them.
MEMORY_RULES = {"SPK001", "SPK002", "SPK007", "SPK011", "SPK015", "SPK016", "SPK017", "SPK018", "SPK019", "SPK020",
                "SPK023", "SPK025"}
MIN_SECONDS = 0.5             # below this, Spark's own scheduling noise is larger than most differences
MIN_SAVING = 10 * 1024 ** 2   # ignore shuffle and memory savings smaller than this

LABELS = {
    "confirmed": ("Confirmed", "#1a7f37"),
    "safe": ("Safe to apply", "#1a7f37"),
    "trade_off": ("Changes the result", "#0969da"),
    "not_ready": ("Not ready yet", "#9a6700"),
    "no_gain": ("No real gain", "#9a6700"),
    "slower": ("Slower", "#cf222e"),
    "results_differ": ("Results differ", "#cf222e"),
    "failed": ("Suggestion failed", "#cf222e"),
    "inconclusive": ("Inconclusive", "#57606a"),
}
# Verdicts that say something about the suggestion; the others are left out of the rate.
DECIDED = ("confirmed", "no_gain", "slower", "results_differ", "failed")

_history: dict[tuple[str, str], tuple[str, bool]] = {}  # (rule, where) -> (verdict, sampled)


@dataclass
class Run:
    seconds: float
    shuffle: int | None = None  # bytes written to shuffle
    spill: int | None = None    # bytes spilled to disk
    read: int | None = None     # bytes read from storage
    driver: int | None = None   # bytes of results sent to the driver
    memory: int | None = None   # peak execution memory of the largest stage
    cached: int | None = None   # bytes still cached when the code ended


@dataclass
class Check:
    ok: bool | None  # True = passed, False = needs attention, None = information
    text: str


# ----------------------------------------------------------------------------------------
# Formatting
# ----------------------------------------------------------------------------------------

def _bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def _seconds(s: float) -> str:
    return f"{s:.2f} s" if s < 10 else f"{s:.1f} s" if s < 120 else f"{s / 60:.1f} min"


def _change(before: float, after: float) -> str:
    if not before:
        return "" if not after else "new"
    pct = (after - before) / before * 100
    return "same" if abs(pct) < 0.5 else f"{pct:+.0f}%"


def _short_error(e: BaseException) -> str:
    """The line that says what went wrong; Spark wraps it in long Java and Python stack traces."""
    lines = [ln.strip() for ln in str(e).splitlines() if ln.strip()]
    text = f"{type(e).__name__}: {lines[0] if lines else 'no message'}"
    causes = [ln[len("Caused by: "):] for ln in lines if ln.startswith("Caused by: ")]
    inner = [ln for ln in lines if re.match(r"[A-Za-z_][\w.]*(Error|Exception)\b", ln)]
    if type(e).__name__ == "PythonException" and inner:       # raised in the user's own function
        text = inner[-1]
    elif type(e).__name__ == "Py4JJavaError" and (causes or len(lines) > 1):
        text = (causes[-1] if causes else lines[1]).lstrip(": ")
    return text if len(text) <= 240 else text[:237] + "..."


def _out_of_memory(e: BaseException) -> bool:
    return isinstance(e, MemoryError) or re.search(
        r"OutOfMemory|exceeding memory limits|maxResultSize|Cannot broadcast the table|StackOverflowError|"
        r"Not enough memory|GC overhead", str(e)) is not None


# ----------------------------------------------------------------------------------------
# Running code and reading Spark's metrics
# ----------------------------------------------------------------------------------------

def _is_df(x: object) -> bool:
    return hasattr(x, "schema") and hasattr(x, "write") and hasattr(x, "toDF")


def _is_rdd(x: object) -> bool:
    return hasattr(x, "mapPartitions") and hasattr(x, "getNumPartitions")


def _materialize(result: object) -> None:
    if _is_df(result):
        result.write.format("noop").mode("overwrite").save()  # computes every column, stores nothing
    elif _is_rdd(result):
        result.count()
    elif isinstance(result, dict):
        for value in result.values():
            _materialize(value)


class NotReady(Exception):
    """A place in the cell that the user still has to fill in."""


def todo(text: str = "") -> None:
    """Marks a place to fill in. measure() reports it instead of running anything."""
    raise NotReady(text)


def _unfilled(fn: Callable) -> list[str]:
    """Texts of the todo() markers in a function, found without running it."""
    found, stack = [], [getattr(fn, "__code__", None)]
    while stack:
        code = stack.pop()
        if code is None:
            continue
        for const in code.co_consts:
            if hasattr(const, "co_consts"):
                stack.append(const)
            elif isinstance(const, str) and const.startswith("FILL IN: ") and const[9:] not in found:
                found.append(const[9:])
    return found


_written: list | None = None  # while comparing results: what run() was given


def run(result: object) -> None:
    """Stands in for a write: computes a DataFrame completely and stores nothing."""
    if _written is not None:
        _written.append(_snapshot(result))
    else:
        _materialize(result)


def _dataframe_classes() -> list[type]:
    import importlib

    found = []
    for module in ("pyspark.sql.dataframe", "pyspark.sql.classic.dataframe", "pyspark.sql.connect.dataframe"):
        try:
            cls = importlib.import_module(module).DataFrame
        except Exception:  # noqa: BLE001 - this kind of session isn't installed
            continue
        if cls not in found:
            found.append(cls)
    return found


def _is_cached(df) -> bool:
    level = df.storageLevel
    return bool(level.useMemory or level.useDisk)


@contextlib.contextmanager
def _isolated(conf: dict | None = None):
    """Run one version without side effects on the other: its caches are dropped and settings restored after it.

    Spark shares cached data between equal queries, so without this the second version would read the first one's
    cache. DataFrames the notebook had cached before stay cached. Printed output is hidden: it would repeat 8 times.
    """
    ours, patched, saved = [], [], []

    def tracked(original):
        def wrapper(self, *args, **kwargs):
            try:
                new = not _is_cached(self)
            except Exception:  # noqa: BLE001
                new = False
            out = original(self, *args, **kwargs)
            if new:
                ours.append(self)
            return out
        return wrapper

    spark = None
    if conf:
        from pyspark.sql import SparkSession

        spark = SparkSession.getActiveSession()
    try:
        for key, value in (conf or {}).items():
            saved.append((key, spark.conf.get(key, None)))
            spark.conf.set(key, value)
        for cls in _dataframe_classes():
            for name in ("cache", "persist"):
                if name in cls.__dict__:
                    patched.append((cls, name, cls.__dict__[name]))
                    setattr(cls, name, tracked(cls.__dict__[name]))
        with contextlib.redirect_stdout(io.StringIO()):
            yield
    finally:
        for cls, name, original in patched:
            setattr(cls, name, original)
        for df in ours:
            with contextlib.suppress(Exception):
                df.unpersist(True)
        for key, value in reversed(saved):
            with contextlib.suppress(Exception):
                spark.conf.unset(key) if value is None else spark.conf.set(key, value)


def _cached_bytes(sc) -> int | None:
    try:
        return sum(info.memSize() + info.diskSize() for info in sc._jsc.sc().getRDDStorageInfo())
    except Exception:  # noqa: BLE001
        return None


def _spark_context():
    """The classic SparkContext, or None on Spark Connect / serverless, which hide it."""
    try:
        from pyspark.sql import SparkSession

        session = SparkSession.getActiveSession()
        sc = session.sparkContext if session is not None else None
        return sc if sc is not None and sc._jsc is not None else None
    except Exception:  # noqa: BLE001 - every platform refuses in its own way
        return None


def _stage_totals(sc, group: str) -> tuple[int, ...] | None:
    try:
        jsc = sc._jsc.sc()
        try:
            jsc.listenerBus().waitUntilEmpty(5000)  # metrics arrive asynchronously
        except Exception:  # noqa: BLE001
            return None
        tracker, store = sc.statusTracker(), jsc.statusStore()
        shuffle = spill = read = driver = memory = 0
        for job in tracker.getJobIdsForGroup(group):
            info = tracker.getJobInfo(job)
            for stage_id in (info.stageIds if info else ()):
                stage = store.lastStageAttempt(stage_id)
                shuffle += stage.shuffleWriteBytes()
                spill += stage.diskBytesSpilled()
                read += stage.inputBytes()
                driver += stage.resultSize()
                memory = max(memory, stage.peakExecutionMemory())
        return shuffle, spill, read, driver, memory
    except Exception:  # noqa: BLE001 - internal API: time and result checks still work without it
        return None


def _timed(fn: Callable[[], object]) -> Run:
    sc = _spark_context()
    if sc is None:
        start = time.perf_counter()
        _materialize(fn())
        return Run(time.perf_counter() - start)
    group = f"sparkcheck-{uuid.uuid4()}"
    keys = ("spark.jobGroup.id", "spark.job.description")
    saved = [(k, sc.getLocalProperty(k)) for k in keys]
    cached = _cached_bytes(sc)
    sc.setLocalProperty(keys[0], group)
    sc.setLocalProperty(keys[1], "sparkcheck measure")
    try:
        start = time.perf_counter()
        _materialize(fn())
        seconds = time.perf_counter() - start
    finally:
        for k, v in saved:
            sc.setLocalProperty(k, v)
    left = _cached_bytes(sc)
    totals = _stage_totals(sc, group)
    return Run(seconds, *(totals or ()), cached=None if cached is None or left is None else max(left - cached, 0))


# ----------------------------------------------------------------------------------------
# Comparing results
# ----------------------------------------------------------------------------------------

@dataclass
class _Shape:
    columns: list[tuple[str, str]]  # (name, type), sorted by name
    exact: list = field(default_factory=list)    # expressions that must match exactly
    floats: list = field(default_factory=list)   # positional names of float/double columns
    skipped: list[str] = field(default_factory=list)
    sorted_lists: bool = False
    df: object = None


def _shape(df) -> _Shape:
    from pyspark.sql import functions as F

    fields = [(f.name, f.dataType.simpleString(), f"c{i}") for i, f in enumerate(df.schema.fields)]
    fields.sort(key=lambda f: (f[0], f[1]))
    shape = _Shape([(n, t) for n, t, _ in fields], df=df.toDF(*[f"c{i}" for i in range(len(fields))]))
    for name, kind, col in fields:
        if kind in ("float", "double"):
            shape.floats.append(col)
        elif "map<" in kind or "variant" in kind:
            shape.skipped.append(name)  # Spark can't hash these
        elif kind.startswith("array<") and not kind.startswith(("array<struct", "array<array")):
            shape.exact.append(F.sort_array(F.col(col)))  # collect_list order is never guaranteed
            shape.sorted_lists = True
        else:
            shape.exact.append(F.col(col))
    return shape


def _hash(columns: list, salt: int):
    from pyspark.sql import functions as F

    # xxhash64 skips nulls, so (null, 'a') and ('a', null) would collide without the flags
    return F.xxhash64(F.lit(salt), *[x for c in columns for x in (c.isNull(), c)])


def _fingerprint(shape: _Shape) -> tuple:
    """(row count, two order-independent checksums of every row)."""
    from pyspark.sql import functions as F

    cols = shape.exact + [F.col(c) + F.lit(0.0) for c in shape.floats]  # + 0.0 turns -0.0 into 0.0
    hashed = shape.df.select(_hash(cols, 1).alias("a"), _hash(cols, 2).alias("b"))
    row = hashed.agg(F.count(F.lit(1)), F.sum(F.col("a").cast("decimal(38,0)")),
                     F.sum(F.col("b").cast("decimal(38,0)"))).collect()[0]
    return tuple(row)


def _match_with_tolerance(a: _Shape, b: _Shape, tolerance: float) -> bool:
    """Decimals computed in another order differ in the last digits: compare them per group of equal keys."""
    from pyspark.sql import functions as F

    def grouped(shape: _Shape, side: str):
        aggs = [F.count(F.lit(1)).alias(f"{side}n")]
        for i, c in enumerate(shape.floats):
            x = F.col(c)
            aggs += [F.count(x).alias(f"{side}{i}k"), F.sum(x).alias(f"{side}{i}s"), F.min(x).alias(f"{side}{i}l"),
                     F.max(x).alias(f"{side}{i}h"), F.sum(F.abs(x)).alias(f"{side}{i}m")]
        keyed = shape.df.withColumn(f"{side}key", _hash(shape.exact, 1)).withColumn(f"{side}key2", _hash(shape.exact, 2))
        return keyed.groupBy(f"{side}key", f"{side}key2").agg(*aggs)

    left, right = grouped(a, "l"), grouped(b, "r")
    joined = left.join(right, (left["lkey"] == right["rkey"]) & (left["lkey2"] == right["rkey2"]), "full")
    same = F.col("ln").eqNullSafe(F.col("rn"))
    for i in range(len(a.floats)):
        same &= F.col(f"l{i}k").eqNullSafe(F.col(f"r{i}k"))
        allowed = F.greatest(F.col(f"l{i}m"), F.col(f"r{i}m")) * F.lit(tolerance)
        for part in "slh":
            x, y = F.col(f"l{i}{part}"), F.col(f"r{i}{part}")
            same &= x.eqNullSafe(y) | F.coalesce(F.abs(x - y) <= allowed, F.lit(False))
    return joined.filter(~same).limit(1).count() == 0


def _same(a: _Shape, fa: tuple, b: _Shape, fb: tuple, tolerance: float) -> bool:
    if fa == fb:
        return True
    return bool(a.floats) and fa[0] == fb[0] and _match_with_tolerance(a, b, tolerance)


def _column_difference(a: list[tuple[str, str]], b: list[tuple[str, str]]) -> str:
    names_a, names_b = [n for n, _ in a], [n for n, _ in b]
    if names_a != names_b:
        missing = sorted(set(names_a) - set(names_b))
        extra = sorted(set(names_b) - set(names_a))
        parts = [f"missing {', '.join(missing)}" if missing else "", f"extra {', '.join(extra)}" if extra else ""]
        return "different columns: " + ("; ".join(p for p in parts if p) or "a repeated name")
    return "different types: " + ", ".join(f"{n} {t} -> {u}" for (n, t), (_, u) in zip(a, b) if t != u)


@dataclass
class _Snap:
    """A result, reduced to what is needed to compare it with the other version's."""

    kind: str                     # dataframe, rdd, pandas, plain, none, many, other
    value: object = None
    fingerprint: tuple = ()


def _rdd_fingerprint(rdd) -> tuple:
    # Defined here so that Spark ships the code itself: workers may not have sparkcheck installed.
    def digest(part):
        import hashlib

        def text(x):
            if isinstance(x, (list, tuple)):
                return "(" + ",".join(text(v) for v in x) + ")"
            if isinstance(x, dict):
                return "{" + ",".join(sorted(text(k) + ":" + text(v) for k, v in x.items())) + "}"
            if hasattr(x, "__iter__") and not isinstance(x, (str, bytes)):
                return "(" + ",".join(text(v) for v in x) + ")"   # groupByKey's ResultIterable
            return repr(x)

        n = total = 0
        for item in part:
            n += 1
            total += int.from_bytes(hashlib.blake2b(text(item).encode("utf-8", "replace"), digest_size=16).digest(), "big")
        yield n, total

    parts = rdd.mapPartitions(digest).collect()
    return sum(n for n, _ in parts), sum(t for _, t in parts)


def _snapshot(value: object) -> _Snap:
    if value is None:
        return _Snap("none")
    if _is_df(value):
        shape = _shape(value)
        return _Snap("dataframe", shape, _fingerprint(shape))
    if _is_rdd(value):
        return _Snap("rdd", value, _rdd_fingerprint(value))
    if type(value).__module__.split(".")[0] == "pandas" and hasattr(value, "to_numpy"):
        return _Snap("pandas", value.to_frame() if not hasattr(value, "columns") else value)
    if isinstance(value, dict) and value and len(value) <= 20 and all(isinstance(k, str) for k in value):
        return _Snap("many", {k: _snapshot(v) for k, v in value.items()})
    if type(value).__module__.split(".")[0] == "numpy" and hasattr(value, "tolist"):
        return _Snap("plain", value.tolist())
    try:
        copied = copy.deepcopy(value)
        if type(value).__eq__ is not object.__eq__ and isinstance(copied == value, bool):
            return _Snap("plain", copied)
    except Exception:  # noqa: BLE001 - connections, sessions, models...
        pass
    return _Snap("other", type(value).__name__)


def _close(a: object, b: object, tolerance: float) -> bool:
    if isinstance(a, float) and isinstance(b, (int, float)) or isinstance(b, float) and isinstance(a, int):
        return a == b or (math.isnan(a) and math.isnan(b)) or math.isclose(a, b, rel_tol=tolerance)
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(_close(x, y, tolerance) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_close(a[k], b[k], tolerance) for k in a)
    return bool(a == b)


def _same_items(a: list, b: list, tolerance: float) -> tuple[bool, bool]:
    """(same, same only when order is ignored)."""
    if _close(a, b, tolerance):
        return True, False
    if len(a) != len(b):
        return False, False
    return _close(sorted(a, key=repr), sorted(b, key=repr), tolerance), True


def _compare(a: _Snap, b: _Snap, tolerance: float) -> tuple[str, list[Check]]:
    """("" or how the results differ, checks to show)."""
    if a.kind == "many" and b.kind == "many":
        problems, checks = [], []
        shared = [k for k in a.value if k in b.value]
        only = [k for k in [*a.value, *b.value] if k not in shared]
        if not shared:
            return f"The two versions return different things: {', '.join(only)}.", []
        if only:
            checks.append(Check(False, f"Not compared, only one version returns it: {', '.join(only)}"))
        for name in shared:
            problem, found = _compare(a.value[name], b.value[name], tolerance)
            problems += [f"{name}: {problem}"] if problem else []
            checks += [Check(c.ok, f"{name}: {c.text}") for c in found]
        return " ".join(problems), checks
    if a.kind != b.kind:
        kinds = {"none": "nothing", "plain": "a plain value", "dataframe": "a DataFrame", "rdd": "an RDD",
                 "pandas": "pandas data", "many": "several values", "other": "another kind of object"}
        return f"The original gives {kinds[a.kind]}, the suggestion {kinds[b.kind]}.", []
    if a.kind == "none":
        return "", []
    if a.kind == "other":
        return "", [Check(None, f"Not compared: a {a.value} can't be compared")]
    if a.kind == "dataframe":
        return _compare_dataframes(a, b, tolerance)
    if a.kind == "rdd":
        n, m = a.fingerprint[0], b.fingerprint[0]
        if n != m:
            return f"The original returns {n:,} items and the suggestion {m:,}.", []
        if a.fingerprint != b.fingerprint:
            if n > 200_000 or not _same_items(a.value.collect(), b.value.collect(), tolerance)[0]:
                return f"Both return {n:,} items, but the values differ.", []
        return "", [Check(True, f"Same result: {n:,} item{'s'[:n != 1]}")]
    if a.kind == "pandas":
        x, y = a.value, b.value
        if len(x) != len(y) or sorted(map(str, x.columns)) != sorted(map(str, y.columns)):
            return f"The original returns {x.shape[0]:,} rows and {x.shape[1]} columns, the suggestion {y.shape[0]:,} and " \
                   f"{y.shape[1]}.", []
        rows = [sorted(d[sorted(d.columns, key=str)].itertuples(index=False, name=None), key=repr) for d in (x, y)]
        if not _close(*rows, tolerance):
            return f"Both return {len(x):,} rows, but the values differ.", []
        return "", [Check(True, f"Same result: {len(x):,} rows, {x.shape[1]} columns")]
    x, y = a.value, b.value
    if {type(x), type(y)} == {list, set}:      # the usual fix for slow lookups
        same = set(x) == set(y)
        return ("", [Check(True, f"Same distinct items: {len(set(x)):,} (one is a list, the other a set)")]) if same else \
            ("The list and the set hold different items.", [])
    if isinstance(x, list) and isinstance(y, list):
        same, reordered = _same_items(x, y, tolerance)
        if not same:
            return (f"The original returns {len(x):,} items and the suggestion {len(y):,}." if len(x) != len(y)
                    else f"Both return {len(x):,} items, but the values differ."), []
        return "", [Check(True, f"Same result: {len(x):,} item{'s'[:len(x) != 1]}"),
                    *([Check(None, "The items come in a different order")] if reordered else [])]
    short = [r if len(r) <= 80 else r[:77] + "..." for r in (repr(x), repr(y))]
    if not _close(x, y, tolerance):
        return f"The original gives {short[0]}, the suggestion {short[1]}.", []
    return "", [Check(True, f"Same result: {short[0]}")]


def _compare_dataframes(a: _Snap, b: _Snap, tolerance: float) -> tuple[str, list[Check]]:
    old, new = a.value, b.value
    if old.columns != new.columns:
        return f"The suggestion returns {_column_difference(old.columns, new.columns)}.", []
    n, m = a.fingerprint[0], b.fingerprint[0]
    if not _same(old, a.fingerprint, new, b.fingerprint, tolerance):
        return (f"The original returns {n:,} rows and the suggestion {m:,}." if n != m
                else f"Both return {n:,} rows, but the values differ."), []
    cols = len(old.columns)
    checks = [Check(True, f"Same result: {n:,} row{'s'[:n != 1]}, {cols} column{'s'[:cols != 1]}")]
    if old.floats and a.fingerprint != b.fingerprint:
        checks.append(Check(None, "Decimal values match within rounding error"))
    if old.sorted_lists:
        checks.append(Check(None, "Order of items inside lists was ignored"))
    if old.skipped:
        checks.append(Check(False, f"Not compared (map or variant type): {', '.join(old.skipped)}"))
    return "", checks


def _is_empty(s: _Snap) -> bool:
    if s.kind == "many":
        return all(_is_empty(v) for v in s.value.values())
    return s.kind in ("dataframe", "rdd") and not s.fingerprint[0]


# ----------------------------------------------------------------------------------------
# Data quality of the join / grouping keys
# ----------------------------------------------------------------------------------------

def _key_checks(name: str, df, keys: list[str], must_be_unique: bool) -> list[Check]:
    from pyspark.sql import functions as F

    has_null = F.lit(False)
    for k in keys:
        has_null = has_null | F.col(k).isNull()
    counts = df.groupBy(*keys).agg(F.count(F.lit(1)).alias("__n")).withColumn("__null", has_null)
    n = F.col("__n")
    valid = ~F.col("__null")
    rows, nulls, distinct, repeated, biggest = counts.agg(
        F.coalesce(F.sum(n), F.lit(0)), F.coalesce(F.sum(F.when(F.col("__null"), n)), F.lit(0)),
        F.count(F.when(valid, n)), F.count(F.when(valid & (n > 1), n)), F.coalesce(F.max(F.when(valid, n)), F.lit(0)),
    ).collect()[0]
    key = ", ".join(keys)
    out = []
    if must_be_unique:
        if repeated:
            out.append(Check(False, f"{name}: {repeated:,} values of {key} appear more than once, so this rewrite "
                                    f"can change totals. It is only safe with one row per {key}."))
        else:
            out.append(Check(True, f"{name}: one row per {key}"))
    if nulls:
        out.append(Check(False, f"{name}: {nulls:,} of {rows:,} rows have a null {key}; they never match in a join"))
    else:
        out.append(Check(True, f"{name}: no null {key} in {rows:,} rows"))
    if not must_be_unique and distinct > 1:
        average = (rows - nulls) / distinct
        if biggest >= 10 * average and biggest >= 0.1 * rows:
            out.append(Check(False, f"{name}: skewed, one {key} holds {biggest / rows:.0%} of the rows "
                                    f"({biggest / average:,.0f} times the average)"))
        else:
            out.append(Check(True, f"{name}: no strong skew on {key}"))
    return out


# ----------------------------------------------------------------------------------------
# Result
# ----------------------------------------------------------------------------------------

@dataclass
class Summary:
    """Share of measured suggestions that were not confirmed, in this session."""

    counts: dict[str, int]
    sampled: int

    @property
    def decided(self) -> int:
        return sum(self.counts.get(v, 0) for v in DECIDED)

    @property
    def not_confirmed(self) -> int:
        return self.decided - self.counts.get("confirmed", 0)

    @property
    def false_positive_rate(self) -> float | None:
        return self.not_confirmed / self.decided if self.decided else None

    def __str__(self) -> str:
        if not self.decided:
            return "False positives: nothing measured conclusively yet"
        text = (f"False positives: {self.not_confirmed} of {self.decided} measured suggestions not confirmed "
                f"({self.false_positive_rate:.0%})")
        if self.sampled:
            text += f", {self.sampled} on a sample"
        if self.decided < 20:
            text += ". Too few to generalize"
        return text

    __repr__ = __str__


def measure_summary() -> Summary:
    counts: dict[str, int] = {}
    for verdict, _ in _history.values():
        counts[verdict] = counts.get(verdict, 0) + 1
    return Summary(counts, sum(s for v, s in _history.values() if v in DECIDED))


def reset_measurements() -> None:
    _history.clear()


@dataclass
class Measurement:
    verdict: str
    reason: str
    rule: str = ""
    where: str = ""
    before: list[Run] = field(default_factory=list)
    after: list[Run] = field(default_factory=list)
    checks: list[Check] = field(default_factory=list)
    sample: float | None = None
    summary: Summary | None = None

    @property
    def speedup(self) -> float | None:
        if not self.before or not self.after:
            return None
        return _median(self.before, "seconds") / max(_median(self.after, "seconds"), 1e-9)

    def metrics(self) -> list[tuple[str, str, str, str]]:
        """(name, before, after, change) rows."""
        if not self.before or not self.after:
            return []
        out = []
        for label, attr, show in (("Time (median)", "seconds", _seconds), ("Shuffle", "shuffle", _bytes),
                                  ("Spilled to disk", "spill", _bytes), ("Read from storage", "read", _bytes),
                                  ("Sent to the driver", "driver", _bytes), ("Peak memory", "memory", _bytes),
                                  ("Left in cache", "cached", _bytes)):
            b, a = _median(self.before, attr), _median(self.after, attr)
            if b is None or a is None or (attr != "seconds" and not b and not a):
                continue
            if attr == "driver" and max(b, a) < 1024 ** 2:   # every task reports a few KB of its own statistics
                continue
            out.append((label, show(b), show(a), _change(b, a)))
        spread = [f"{_seconds(min(r.seconds for r in runs))} to {_seconds(max(r.seconds for r in runs))}"
                  for runs in (self.before, self.after)]
        out.insert(1, (f"Range of {len(self.before)} runs", *spread, ""))
        return out

    def __str__(self) -> str:
        head = " ".join(x for x in ("sparkcheck", self.rule, f"({self.where})" if self.where else "") if x)
        lines = [f"{head}: {LABELS[self.verdict][0]}", f"  {self.reason}"]
        if self.sample:
            lines.append(f"  Measured on a {self.sample:.0%} sample; the gain on all data can differ")
        rows = self.metrics()
        if rows:
            lines.append(f"  {'':22}{'original':>20}{'suggested':>20}")
            lines += [f"  {n:22}{b:>20}{a:>20}  {c}" for n, b, a, c in rows]
        lines += [f"  [{ {True: 'ok', False: '!!', None: '--'}[c.ok] }] {c.text}" for c in self.checks]
        if self.summary:
            lines.append(f"  {self.summary}")
        return "\n".join(lines)

    __repr__ = __str__

    def _repr_html_(self) -> str:
        e = html.escape
        label, color = LABELS[self.verdict]
        td = "padding:3px 14px 3px 0;text-align:left;border:0;background:none;color:#1f2328"
        muted = "color:#57606a"
        parts = [
            '<div style="max-width:720px;background:#fff;color:#1f2328;border:1px solid #d0d7de;border-radius:8px;'
            'padding:14px 18px;font:13px/1.5 system-ui,-apple-system,\'Segoe UI\',sans-serif">',
            f'<div><strong style="font-size:15px;color:{color}">{e(label)}</strong> '
            f'<span style="{muted}">{e(" · ".join(x for x in (self.rule, self.where) if x))}</span></div>',
            f'<div style="margin:2px 0 8px">{e(self.reason)}</div>',
        ]
        if self.sample:
            parts.append(f'<div style="{muted};margin-bottom:8px">Measured on a {self.sample:.0%} sample; '
                         "the gain on all data can differ.</div>")
        rows = self.metrics()
        if rows:
            parts.append('<table style="border-collapse:collapse;border:0;margin:0 0 8px;font-size:13px"><tr>'
                         + "".join(f'<th style="{td};{muted};font-weight:400">{h}</th>'
                                   for h in ("", "Original", "Suggested", "Change")) + "</tr>")
            for n, b, a, c in rows:
                parts.append(f'<tr style="background:none"><td style="{td}">{e(n)}</td><td style="{td}">{e(b)}</td>'
                             f'<td style="{td}">{e(a)}</td><td style="{td}"><strong>{e(c)}</strong></td></tr>')
            parts.append("</table>")
        marks = {True: ("✓", "#1a7f37"), False: ("!", "#cf222e"), None: ("–", "#57606a")}
        for c in self.checks:
            mark, mc = marks[c.ok]
            parts.append(f'<div><strong style="display:inline-block;width:16px;color:{mc}">{mark}</strong>{e(c.text)}</div>')
        if self.summary:
            parts.append(f'<div style="{muted};border-top:1px solid #d0d7de;margin-top:10px;padding-top:8px">'
                         f"{e(str(self.summary))}</div>")
        return "".join(parts) + "</div>"


def _median(runs: list[Run], attr: str) -> float | None:
    values = [getattr(r, attr) for r in runs]
    return None if any(v is None for v in values) else statistics.median(values)


def _saving(before: list[Run], after: list[Run], rule: str, sample: float | None) -> str:
    """What the suggestion saves besides time, if it is a lot."""
    for attr, text in (("shuffle", "Shuffles {} instead of {}"), ("driver", "Sends {} to the driver instead of {}"),
                       ("cached", "Leaves {} in the cache instead of {}"),
                       ("memory", "Needs {} of memory at its peak instead of {}")):
        if attr == "memory" and rule not in MEMORY_RULES:
            continue
        b, a = _median(before, attr), _median(after, attr)
        if b and a is not None and b - a >= MIN_SAVING * (sample or 1) and a <= 0.8 * b:
            return text.format(_bytes(a), _bytes(b))
    return ""


def _judge(before: list[Run], after: list[Run], rule: str, min_gain: float, changes: str = "",
           sample: float | None = None) -> tuple[str, str]:
    """Verdict for two versions whose results match, or differ on purpose (`changes` says how)."""
    if rule in SAFETY_RULES:
        return "safe", "Same results. This suggestion is about safety, not speed, so timing doesn't decide it."
    b, a = _median(before, "seconds"), _median(after, "seconds")
    gain = 1 - a / b if b else 0.0
    too_fast = max(b, a) < MIN_SECONDS
    faster = max(r.seconds for r in after) < min(r.seconds for r in before)
    slower = min(r.seconds for r in after) > max(r.seconds for r in before)
    saving = _saving(before, after, rule, sample)
    if changes:
        speed = ("too fast to compare" if too_fast else f"{b / max(a, 1e-9):.1f} times faster" if faster and gain >= min_gain
                 else f"{a / b:.1f} times as long" if slower and gain <= -min_gain else "no clear difference in run time")
        return "trade_off", (f"Different on purpose: {changes}. Check that this is what you need. Speed: {speed}."
                             + (f" {saving}." if saving else ""))
    if faster and gain >= min_gain and not too_fast:
        return "confirmed", f"{b / max(a, 1e-9):.1f} times faster with the same results."
    if slower and gain <= -min_gain and not too_fast:
        return "slower", f"The suggestion takes {a / b:.1f} times as long on this data."
    if saving:
        why = "Both are too fast here to compare run times" if too_fast else "Run time shows no clear difference here"
        return "confirmed", f"{saving}, with the same results. {why}; this matters more with more data."
    if rule in MEMORY_RULES:
        speed = (f"It took {-gain:.0%} longer here, though run times vary too much to be sure."
                 if gain <= -min_gain and not too_fast else "It is not clearly slower.")
        return "safe", (f"Same results. {speed} This suggestion protects against running out of memory with more data, "
                        "which a test on this data can't show.")
    if too_fast:
        return "inconclusive", f"Both versions finish in under {MIN_SECONDS} s: too fast to tell apart. Use more data."
    if abs(gain) >= min_gain:
        return "inconclusive", "Run times vary more than the two versions differ. Use more data or more runs."
    return "no_gain", f"Same results, and less than {min_gain:.0%} difference in run time."


# ----------------------------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------------------------

def measure(before: Callable, after: Callable, *, rule: str = "", where: str = "", inputs: dict | None = None,
            sample: float | None = None, keys: dict | None = None, unique: tuple | list = (), changes: str = "",
            before_conf: dict | None = None, after_conf: dict | None = None, runs: int = 3, min_gain: float = 0.10,
            tolerance: float = 1e-9, note: str = "", progress: bool = True) -> Measurement:
    """Run `before` and `after`, compare their results and speed, and return a card.

    before, after  functions returning anything: a DataFrame, RDD, pandas DataFrame, list, number... or a dict of
                   them. They must not write data, since each one runs `runs` + 1 times: use sparkcheck.run(df)
                   in place of a write.
    inputs         {"orders": orders}: passed to both functions as arguments.
    sample         0.1 = use 10% of the first input DataFrame or RDD.
    keys, unique   {"orders": (orders, ["customer_id"])}: check these keys for nulls, skew and, for the
                   names listed in `unique`, duplicates.
    changes        how the suggestion changes the result on purpose, e.g. "it returns at most 1,000 rows". The
                   results are then not compared, and the verdict stays out of the false positive rate.
    before_conf, after_conf   Spark settings for one version only, restored afterwards.
    """
    if runs < 2:
        raise ValueError("runs must be at least 2, to tell a difference from noise")
    if sample is not None and not 0 < sample <= 1:
        raise ValueError("sample must be between 0 and 1, or None for all data")
    if sample == 1:
        sample = None
    missing = list(dict.fromkeys(_unfilled(before) + _unfilled(after)))
    if missing:
        return Measurement("not_ready", "Nothing was run. Replace these markers in the cell first: "
                           + "; ".join(missing) + ".", rule, where)
    inputs = dict(inputs or {})
    if sample:
        first = next((k for k, v in inputs.items() if _is_df(v) or _is_rdd(v)), None)
        if first is None:
            sample = None
        elif _is_df(inputs[first]):
            inputs[first] = inputs[first].sample(fraction=sample, seed=42)
        else:
            inputs[first] = inputs[first].sample(False, sample, 42)

    def fresh() -> dict:
        """Lists and pandas data are copied, so that one run can't change what the next one starts from."""
        return {k: copy.deepcopy(v) if isinstance(v, (list, dict, set, bytearray)) else
                v.copy() if type(v).__module__.split(".")[0] in ("pandas", "numpy") and hasattr(v, "copy") else v
                for k, v in inputs.items()}

    sides = {"original": (before, before_conf), "suggested": (after, after_conf)}
    result = Measurement("inconclusive", "", rule, where, sample=sample)
    if note:
        result.checks.append(Check(False, note))

    def say(text: str) -> None:
        if progress:
            print(f"sparkcheck: {text}", flush=True)

    def finish(verdict: str, reason: str) -> Measurement:
        result.verdict, result.reason = verdict, reason
        _history[(rule, where or f"#{len(_history) + 1}")] = (verdict, bool(sample))
        result.summary = measure_summary()
        return result

    def outcome(side: str) -> _Snap:
        """Run one version and capture its result, including everything it would have written."""
        global _written
        fn, conf = sides[side]
        with _isolated(conf):
            args = fresh()
            _written = []
            try:
                value = fn(**args)
                written, _written = _written, None
                if changes:
                    _materialize(value)
                    return _Snap("none")
                if type(value).__name__ == "Column":
                    raise TypeError("must return a DataFrame or a value, not a Column: use it in a select() first")
                snap = _snapshot(value)
            finally:
                _written = None
        parts = {f"write {i}": w for i, w in enumerate(written, 1)}
        if not parts:
            return snap
        if snap.kind == "many":
            parts.update(snap.value)
        elif snap.kind != "none" and not (isinstance(value, dict) and all(v is None for v in value.values())):
            parts["result"] = snap
        return next(iter(parts.values())) if len(parts) == 1 else _Snap("many", parts)

    if keys:
        say("checking keys")
    for name, (df, columns) in (keys or {}).items():
        try:
            result.checks += _key_checks(name, df, list(columns), name in unique)
        except Exception as e:  # noqa: BLE001 - a failed check must not hide the measurement
            result.checks.append(Check(None, f"{name}: keys not checked ({_short_error(e)})"))
    for name, value in inputs.items():
        with contextlib.suppress(Exception):
            if not sample and _is_df(value) and _is_cached(value):
                result.checks.append(Check(None, f"{name} is already cached in this notebook, for both versions"))

    # 1. Results. Also warms up both versions, so the first timed run isn't penalized.
    say("warming up" if changes else "comparing results")
    snaps, errors, memory = {}, {}, False
    for side in sides:
        try:
            snaps[side] = outcome(side)
        except TypeError as e:
            if "not a Column" in str(e):
                raise
            errors[side] = _short_error(e)
        except Exception as e:  # noqa: BLE001 - failing is a result: the original may be what runs out of memory
            errors[side] = _short_error(e)
            memory = memory or (side == "original" and _out_of_memory(e))
    if len(errors) == 2:
        return finish("inconclusive", f"Both versions failed. Original: {errors['original']}")
    if "suggested" in errors:
        return finish("failed", f"The original runs, the suggestion doesn't: {errors['suggested']}")
    if "original" in errors:
        result.checks.append(Check(None, "Results not compared: the original gave none"))
        if not memory:
            return finish("inconclusive", f"The original fails, so there is nothing to compare with: {errors['original']}. "
                                          "The suggestion runs, but check that it treats this data the way you want.")
        return finish("confirmed", f"The suggestion finishes; the original fails: {errors['original']}")

    old, new = snaps["original"], snaps["suggested"]
    compared = False
    if not changes:
        problem, checks = _compare(old, new, tolerance)
        if problem:
            if _compare(old, outcome("original"), tolerance)[0]:
                return finish("inconclusive", "The original gives a different result each time (random values, or an "
                                              "order that isn't fixed), so the two versions can't be compared.")
            return finish("results_differ", problem)
        if _is_empty(old):
            return finish("inconclusive", "Both versions return 0 rows, so there is nothing to compare. "
                                          + ("Set sample=None to use all data." if sample else "Check the input data."))
        compared = any(c.ok for c in checks)
        result.checks += checks or [Check(None, "Results not compared: this code returns nothing")]

    # 2. Speed, alternating which version goes first.
    for i in range(runs):
        say(f"timing run {i + 1} of {runs}")
        for side in (("original", "suggested") if i % 2 == 0 else ("suggested", "original")):
            fn, conf = sides[side]
            try:
                with _isolated(conf):
                    args = fresh()
                    timed = _timed(lambda: fn(**args))  # noqa: B023 - called at once
            except Exception as e:  # noqa: BLE001
                result.before, result.after = [], []
                if side == "suggested":
                    return finish("failed", f"The suggestion failed while being timed: {_short_error(e)}")
                return finish("inconclusive", f"The original failed while being timed: {_short_error(e)}")
            (result.before if side == "original" else result.after).append(timed)
    if result.before[0].shuffle is None:
        result.checks.append(Check(None, "This platform hides Spark's shuffle and memory figures; only time was measured"))
    verdict, reason = _judge(result.before, result.after, rule, min_gain, changes, sample)
    if not compared and verdict in ("confirmed", "safe"):
        reason = reason.replace("with the same results", "but the results were not compared") \
            .replace("Same results. ", "Results were not compared. ")
    return finish(verdict, reason)
