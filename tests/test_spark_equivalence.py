"""End-to-end check against a real Spark: sparkcheck's suggested code must give the same result as the original.

Each case runs the snippet as written, then runs it with sparkcheck's suggested change applied (in memory),
on the same data (with nulls, empty strings, tabs, Unicode, negative numbers...), and compares results.

Skipped when pyspark is not installed. Run with:  pip install pyspark && pytest tests/test_spark_equivalence.py
"""

from __future__ import annotations

import glob
import os
import textwrap

import pytest

pyspark = pytest.importorskip("pyspark")

from sparkcheck.analyzer import Options, analyze_text  # noqa: E402
from sparkcheck.edits import apply_edits  # noqa: E402

SPARK = Options(complexity=False)
PRELUDE = (
    "from pyspark.sql import functions as F\n"
    "from pyspark.sql.functions import udf\n"
    "from pyspark.sql.types import IntegerType, StringType, DoubleType, BooleanType, LongType\n"
)


@pytest.fixture(scope="module")
def spark():
    # A SPARK_HOME pointing at another Spark version breaks the pip-installed pyspark: ignore it here.
    home = os.environ.get("SPARK_HOME")
    if home and not glob.glob(os.path.join(home, "jars", f"spark-core_*-{pyspark.__version__}.jar")):
        os.environ.pop("SPARK_HOME")
    for var in ("PYSPARK_DRIVER_PYTHON", "PYSPARK_DRIVER_PYTHON_OPTS"):
        os.environ.pop(var, None)
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").appName("sparkcheck-equivalence")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
               # Arrow (pandas UDFs) on Spark 3.5 with Java 17+ needs these JVM flags
               .config("spark.driver.extraJavaOptions", "-Dio.netty.tryReflectionSetAccessible=true "
                       "--add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
               .getOrCreate())
    yield session
    session.stop()


def rewrite(code: str, rule: str) -> tuple[str, str]:
    """(original, original with every `rule` suggestion applied)."""
    original = PRELUDE + textwrap.dedent(code).lstrip("\n")
    edits = [e for f in analyze_text(original, opts=SPARK).findings if f.rule == rule for e in f.edits]
    assert edits, f"sparkcheck made no {rule} suggestion for this snippet"
    return original, apply_edits(original, edits)


def run(code: str, spark, **inputs):
    ns = {"spark": spark, **inputs}
    exec(compile(code, "<case>", "exec"), ns)  # noqa: S102 - our own test snippets
    return ns["out"]


def rows(df):
    return [tuple(r) for r in df.collect()]


def assert_same(code: str, spark, *, rule: str, compare=rows, **inputs):
    original, fixed = rewrite(code, rule)
    before = run(original, spark, **inputs)
    after = run(fixed, spark, **inputs)
    b, a = (compare(before), compare(after)) if compare else (before, after)
    assert b == a, f"results differ\n--- original ---\n{original}\n--- rewritten ---\n{fixed}"
    return fixed


# --------------------------------------------------------------------------------------
# Test data
# --------------------------------------------------------------------------------------

STRINGS = [None, "", " us ", "\tus\n", "Ab-c.d", "hello world", "o'neil", "ß straße", "ǆemal", "😀ab", "  ",
           "x\u00a0", "ABC-123", "\x1cpad\x1f", "\u2003em\u3000"]


@pytest.fixture(scope="module")
def sdf(spark):
    return spark.createDataFrame([(i, s) for i, s in enumerate(STRINGS)], "id INT, s STRING")


@pytest.fixture(scope="module")
def ndf(spark):
    values = [(-15, -2.5, "a"), (0, 0.0, "b"), (7, 0.25, "c"), (15, 0.35, "d"), (99, 2.5, "e"), (100, 1.005, "f"),
              (-1, -0.5, "g"), (123456, 3.14159, "h")]
    return spark.createDataFrame(values, "n INT, x DOUBLE, name STRING")


# --------------------------------------------------------------------------------------
# SPK005  count() emptiness  ->  isEmpty()
# --------------------------------------------------------------------------------------

@pytest.mark.parametrize("expr", ["df.count() > 0", "df.count() != 0", "df.count() >= 1", "df.count() == 0",
                                  "df.count() < 1", "0 < df.count()", "0 == df.count()", "1 > df.count()"])
@pytest.mark.parametrize("empty", [True, False])
def test_emptiness(spark, expr, empty):
    df = spark.range(0 if empty else 3)
    assert_same(f"out = {expr}\n", spark, compare=None, df=df, rule="SPK005")


@pytest.mark.parametrize("empty", [True, False])
def test_emptiness_in_if(spark, empty):
    df = spark.range(0 if empty else 3)
    code = """
    out = "none"
    if df.count():
        out = "some"
    if not df.count():
        out = out + "!"
    """
    assert_same(code, spark, compare=None, df=df, rule="SPK005")


# --------------------------------------------------------------------------------------
# SPK003  Python UDF  ->  built-in functions
# --------------------------------------------------------------------------------------

STRING_UDFS = {
    "guarded_strip_upper": """
        @udf(StringType())
        def f(code):
            return code.strip().upper() if code else None
        """,
    "lower": "f = F.udf(lambda s: s.lower() if s is not None else None)\n",
    "replace_then_lower": """
        @udf
        def f(s):
            if s is None:
                return None
            return s.replace("-", "").replace(".", "_").lower()
        """,
    "lstrip_rstrip": """
        @udf
        def f(s):
            if s is None:
                return None
            return s.lstrip() + "|" + s.rstrip()
        """,
    "slice_and_index": """
        @udf
        def f(s):
            if not s:
                return ""
            return s[:3] + s[0] + s[1:4]
        """,
    "length": """
        @udf(IntegerType())
        def f(s):
            return len(s) if s is not None else -1
        """,
    "startswith_in": """
        @udf(BooleanType())
        def f(s):
            if s is None:
                return False
            return s.startswith("A") or s in ("", "  ")
        """,
    "fstring": """
        @udf
        def f(s):
            return f"<{s}>"
        """,
}


@pytest.mark.parametrize("name", list(STRING_UDFS))
def test_string_udfs(spark, sdf, name):
    code = textwrap.dedent(STRING_UDFS[name]) + '\nout = df.select("id", f("s").alias("r")).orderBy("id")\n'
    fixed = assert_same(code, spark, df=sdf, rule="SPK003")
    assert 'f("s")' not in fixed  # the UDF call was really replaced by built-ins


NUMERIC_UDFS = {
    "floor_div_bucket": """
        @udf(IntegerType())
        def f(n, x, name):
            return n // 10 * 10
        """,
    "arith_mod_abs": """
        @udf(LongType())
        def f(n, x, name):
            return abs(n) % 7 + n * 2 - 1
        """,
    "round_int": """
        @udf(IntegerType())
        def f(n, x, name):
            return round(x)
        """,
    "true_division": """
        @udf(DoubleType())
        def f(n, x, name):
            return n / 4
        """,
    "if_elif_else": """
        @udf
        def f(n, x, name):
            if n >= 99:
                return f"{name}: high"
            elif n > 0:
                return f"{name}: low"
            return "none"
        """,
    "chained_compare": """
        @udf(BooleanType())
        def f(n, x, name):
            return 0 <= n < 100 and x != 0
        """,
    "int_cast_and_min_max": """
        @udf(IntegerType())
        def f(n, x, name):
            return max(int(x), n, 0) + min(n, 5)
        """,
}


@pytest.mark.parametrize("name", list(NUMERIC_UDFS))
def test_numeric_udfs(spark, ndf, name):
    code = textwrap.dedent(NUMERIC_UDFS[name]) + '\nout = df.select("n", f("n", "x", "name").alias("r")).orderBy("n")\n'
    assert_same(code, spark, df=ndf, rule="SPK003")


def test_fstring_with_null_matches_python_str_none(spark):
    df = spark.createDataFrame([(1, None), (2, "a")], "id INT, s STRING")
    code = textwrap.dedent(STRING_UDFS["fstring"]) + '\nout = df.select("id", f("s").alias("r")).orderBy("id")\n'
    assert_same(code, spark, df=df, rule="SPK003")


# --------------------------------------------------------------------------------------
# Other rewrites
# --------------------------------------------------------------------------------------

def test_with_column_loop_to_with_columns(spark, ndf):
    code = """
    df2 = df
    for i in range(3):
        df2 = df2.withColumn(f"m{i}", F.when(F.col("n") > i * 10, F.col("x") * i))
    out = df2.orderBy("n")
    """
    fixed = assert_same(code, spark, df=ndf, rule="SPK004")
    assert "withColumns" in fixed


@pytest.mark.parametrize("agg", ["sum", "len", "max", "min"])
def test_group_by_key_to_reduce_by_key(spark, agg):
    pairs = spark.sparkContext.parallelize([("a", 1), ("b", 5), ("a", -3), ("c", 0), ("a", 10), ("b", 2)], 3)
    code = f"out = pairs.groupByKey().mapValues({agg})\n"
    assert_same(code, spark, compare=lambda r: sorted(r.collect()), pairs=pairs, rule="SPK010")


def test_collect_loop_to_local_iterator_keeps_order(spark):
    df = spark.range(0, 50, numPartitions=5)
    code = """
    out = []
    for row in df.collect():
        out.append(row.id)
    """
    assert_same(code, spark, compare=None, df=df, rule="SPK001")


def test_cache_and_unpersist_do_not_change_results(spark, ndf):
    code = """
    big = df.filter("n > 0").withColumn("y", F.col("x") * 2)
    a = big.count()
    b = big.agg(F.sum("y")).first()[0]
    out = (a, b)
    """
    fixed = assert_same(code, spark, compare=None, df=ndf, rule="SPK012")
    assert ".cache()" in fixed


def test_sort_within_partitions_writes_same_rows(spark, ndf, tmp_path):
    path = str(tmp_path / "out")
    code = f"""
    df.orderBy("n").write.mode("overwrite").parquet({path!r})
    out = sorted(tuple(r) for r in spark.read.parquet({path!r}).collect())
    """
    assert_same(code, spark, compare=None, df=ndf, rule="SPK013")


def test_rdd_map_select_suggestion_is_equivalent(spark, ndf):
    """SPK014 is suggestion-only; check that the suggested select() returns the same values."""
    from sparkcheck.analyzer import analyze_text

    code = PRELUDE + "out = df.rdd.map(lambda r: (r.n, r['name'])).collect()\n"
    f = next(x for x in analyze_text(code, opts=SPARK).findings if x.rule == "SPK014")
    suggested = f.code.splitlines()[0].split("#")[0].strip()
    original = run(code, spark, df=ndf)
    via_select = [tuple(r) for r in run(PRELUDE + f"out = {suggested}.collect()\n", spark, df=ndf)]
    assert sorted(original) == sorted(via_select)


@pytest.mark.parametrize("body", ["return s.title() if s else s", "return round(x, 1)"])
def test_known_mismatches_are_not_suggested(spark, body):
    """Spark showed these differ from Python (initcap vs title, decimal vs binary rounding): no rewrite offered."""
    code = PRELUDE + f"@udf\ndef f(s, x):\n    {body}\n\nout = df.select(f('s', 'x'))\n"
    hit = next(x for x in analyze_text(code, opts=SPARK).findings if x.rule == "SPK003")
    assert not hit.edits and "pandas_udf" in hit.code


def test_python_and_spark_really_differ_on_those(spark):
    df = spark.createDataFrame([("o'neil", 0.35)], "s STRING, x DOUBLE")
    from pyspark.sql import functions as F

    row = df.select(F.initcap("s"), F.bround("x", 1)).first()
    assert (row[0], row[1]) != ("o'neil".title(), round(0.35, 1))


# --------------------------------------------------------------------------------------
# Memory (OOM) rules: the claims in the messages and the suggested code, checked on Spark
# --------------------------------------------------------------------------------------

def finding(code: str, rule: str):
    return next(f for f in analyze_text(PRELUDE + textwrap.dedent(code), opts=SPARK).findings if f.rule == rule)


@pytest.mark.parametrize("key", sorted(__import__("sparkcheck.spark_rules", fromlist=["x"]).STARTUP_ONLY_CONFS))
def test_startup_only_settings_cannot_be_set_at_runtime(spark, key):
    """SPK018 says spark.conf.set() rejects these on Spark 3+."""
    assert finding(f"spark.conf.set({key!r}, '1g')", "SPK018")
    from pyspark.errors import AnalysisException
    with pytest.raises(AnalysisException, match="Cannot modify the value of (a|the) Spark config"):
        spark.conf.set(key, "1g")


def test_suggested_setting_values_are_accepted(spark):
    for code in ["spark.conf.set('spark.sql.adaptive.enabled', 'false')",
                 "spark.conf.set('spark.sql.autoBroadcastJoinThreshold', '4g')",
                 "spark.conf.set('spark.sql.execution.arrow.maxRecordsPerBatch', 1000000)",
                 "spark.conf.set('spark.sql.shuffle.partitions', 2)"]:
        suggested = finding(code, "SPK018").code.split("   #")[0]
        old = {k: spark.conf.get(k) for k in ["spark.sql.adaptive.enabled", "spark.sql.autoBroadcastJoinThreshold",
                                              "spark.sql.execution.arrow.maxRecordsPerBatch",
                                              "spark.sql.shuffle.partitions"]}
        try:
            exec(suggested, {"spark": spark})  # noqa: S102 - our own suggestion text
        finally:
            for k, v in old.items():
                spark.conf.set(k, v)
    # builder settings: valid values for a new session's config
    from pyspark import SparkConf
    for code in ["SparkSession.builder.config('spark.driver.maxResultSize', '0')"]:
        args = finding(code, "SPK018").code.split("   #")[0]
        conf = eval("SparkConf()" + args.replace(".config(", ".set(", 1))  # noqa: S307
        assert conf.get("spark.driver.maxResultSize") == "4g"


def test_persist_memory_and_disk_suggestion(spark, ndf):
    original, fixed = rewrite("from pyspark import StorageLevel\nout = df.persist(StorageLevel.MEMORY_ONLY)\n", "SPK020")
    df = ndf.select("*")  # a fresh DataFrame per run: Spark keeps the first storage level it was given
    before = run(original, spark, df=df)
    assert not before.storageLevel.useDisk
    before_rows = rows(before)
    before.unpersist(blocking=True)
    after = run(fixed, spark, df=df)
    assert after.storageLevel.useDisk and after.storageLevel.useMemory
    assert rows(after) == before_rows
    after.unpersist()


def test_local_checkpoint_cuts_the_lineage_and_keeps_rows(spark, ndf):
    """SPK017's suggestion: same rows, and the plan no longer grows with every iteration."""
    def plan_size(df):
        return len(df._jdf.queryExecution().analyzed().toString())

    grown = ndf
    for _ in range(12):
        grown = grown.union(ndf)
    cut = ndf
    for i in range(12):
        cut = cut.union(ndf)
        if i % 10 == 0:
            cut = cut.localCheckpoint()
    assert sorted(rows(grown)) == sorted(rows(cut))
    assert plan_size(cut) < plan_size(grown) / 3


def test_capped_collect_list_suggestion(spark):
    """SPK015's window suggestion keeps at most N values per group and the same values when groups are small."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    df = spark.createDataFrame([(k, v) for k in range(3) for v in range(5 if k else 250)], "k INT, v INT")
    f = finding("out = df.groupBy('k').agg(F.collect_list('v'))", "SPK015")
    assert "Window.partitionBy('k')" in f.code
    w = Window.partitionBy("k").orderBy("v")
    top = df.withColumn("rn", F.row_number().over(w)).filter("rn <= 100")
    capped = {r[0]: sorted(r[1]) for r in top.groupBy("k").agg(F.collect_list("v")).collect()}
    full = {r[0]: sorted(r[1]) for r in df.groupBy("k").agg(F.collect_list("v")).collect()}
    assert len(capped[0]) == 100 and capped[0] == full[0][:100]
    assert capped[1] == full[1] and capped[2] == full[2]
    # the direct aggregates it names exist in this Spark version
    df.groupBy("k").agg(F.count("v"), F.countDistinct("v"), F.max_by("v", "v")).collect()


def test_broadcast_join_suggestion_matches_lookup(spark):
    from pyspark.sql import functions as F

    big = spark.createDataFrame([(i, i % 3) for i in range(20)], "id INT, code INT")
    codes = spark.createDataFrame([(0, "zero"), (1, "one"), (2, "two")], "code INT, name STRING")
    lookup = dict(codes.rdd.collectAsMap())  # what the flagged code did
    expected = sorted((i, c, lookup[c]) for i, c in [(r.id, r.code) for r in big.collect()])
    joined = sorted(tuple(r) for r in big.join(F.broadcast(codes), on="code").select("id", "code", "name").collect())
    assert joined == expected


# --------------------------------------------------------------------------------------
# Techniques from High Performance Spark (SPK021-SPK026), checked on Spark
# --------------------------------------------------------------------------------------

def _plan(df) -> str:
    return df._jdf.queryExecution().executedPlan().toString()


def test_non_equi_join_is_nested_loop_and_equality_fixes_it(spark):
    """SPK021: without an equality Spark can only compare every row with every row."""
    events = spark.createDataFrame([(1, 5), (1, 15), (2, 7)], "user INT, ts INT")
    sess = spark.createDataFrame([(1, 0, 10), (1, 10, 20), (2, 0, 10)], "user INT, s INT, e INT")
    old = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")   # as with tables too big to broadcast
    try:
        assert finding("out = events.join(sess, (events.ts >= sess.s) & (events.ts < sess.e))", "SPK021")
        slow = events.join(sess, (events.ts >= sess.s) & (events.ts < sess.e))
        fast = events.join(sess, (events.user == sess.user) & (events.ts >= sess.s) & (events.ts < sess.e))
        assert "NestedLoopJoin" in _plan(slow) or "CartesianProduct" in _plan(slow)
        assert "SortMergeJoin" in _plan(fast) or "ShuffledHashJoin" in _plan(fast)
        # the equality is only right when rows must share the key, as in this data
        assert sorted(map(tuple, fast.select("ts", "s").collect())) == sorted(
            (r.ts, r.s) for r in slow.collect() if r[0] == r[2])
    finally:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", old)


def test_aggregate_before_join_suggestion(spark):
    """SPK022: the suggested query gives the same result when the right side has one row per key."""
    events = spark.createDataFrame([(1, 5.0), (1, 7.0), (2, 1.0), (3, 2.0)], "user_id INT, amount DOUBLE")
    users = spark.createDataFrame([(1, "AZ"), (2, "DE")], "user_id INT, country STRING")
    code = "out = events.join(users, 'user_id').groupBy('user_id').agg(F.sum('amount'))"
    suggested = finding(code, "SPK022").code.splitlines()[-1]
    ns = {"events": events, "users": users, "F": __import__("pyspark.sql.functions", fromlist=["x"])}
    before = sorted(tuple(r) for r in eval(code.split("= ", 1)[1], ns).collect())  # noqa: S307
    after = sorted(tuple(r)[:2] for r in eval(suggested, ns).select("user_id", "sum(amount)").collect())  # noqa: S307
    assert before == after


def test_generator_partition_function_suggestion(spark):
    """SPK023: the generator version returns the same records."""
    code = "def f(it):\n    return [x * 2 for x in it]\nout = rdd.mapPartitions(f).collect()\n"
    original, fixed = rewrite(code, "SPK023")
    rdd = spark.sparkContext.parallelize(range(100), 4)
    assert "(x * 2 for x in it)" in fixed
    assert run(original, spark, rdd=rdd) == run(fixed, spark, rdd=rdd)


def test_iterator_pandas_udf_runs_setup_once_per_task(spark):
    """SPK024: an Iterator[pd.Series] pandas UDF gives the same values with one setup per task."""
    pd = pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    from typing import Iterator

    from pyspark.sql.functions import pandas_udf, udf

    @udf("double")
    def per_row(x):
        rate = {"k": 1.5}          # stands in for an expensive load
        return x * rate["k"]

    def per_task(batches):
        rate = {"k": 1.5}          # built once for all batches of the task
        for s in batches:
            yield s * rate["k"]

    # real annotation objects: this module uses `from __future__ import annotations` (string hints)
    per_task.__annotations__ = {"batches": Iterator[pd.Series], "return": Iterator[pd.Series]}
    per_task = pandas_udf("double")(per_task)

    df = spark.range(1000).selectExpr("CAST(id AS DOUBLE) AS x")
    try:
        batched = [r[0] for r in df.select(per_task("x")).collect()]
    except Exception as e:  # Arrow on a JVM newer than this Spark supports (e.g. Spark 3.5 on Java 22)
        if "DirectByteBuffer" in str(e) or "sun.misc.Unsafe" in str(e):
            pytest.skip("Arrow can't run on this JVM; CI checks it on Java 17")
        raise
    assert [r[0] for r in df.select(per_row("x")).collect()] == batched


def test_parameterized_sql_suggestion(spark):
    """SPK026: the rewrite returns the same rows, and keeps working for values with quotes."""
    spark.createDataFrame([(1, "AZ"), (2, "Côte d'Ivoire")], "id INT, country STRING") \
        .createOrReplaceTempView("hps_users")
    code = "out = spark.sql(f\"SELECT id FROM {table} WHERE country = '{country}' AND id >= {low}\").collect()\n"
    original, fixed = rewrite(code, "SPK026")
    assert "IDENTIFIER(:table)" in fixed and ":country" in fixed and ":low" in fixed
    values = {"table": "hps_users", "low": 1}
    assert run(original, spark, country="AZ", **values) == run(fixed, spark, country="AZ", **values)
    assert [r.id for r in run(fixed, spark, country="Côte d'Ivoire", **values)] == [2]
    with pytest.raises(Exception):  # the original breaks on the quote
        run(original, spark, country="Côte d'Ivoire", **values)
