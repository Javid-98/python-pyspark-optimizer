"""measure() on a real Spark: right verdicts, and no false "same result" or "results differ"."""

from __future__ import annotations

import glob
import os

import pytest

pyspark = pytest.importorskip("pyspark")

from sparkcheck import api, impact, measure, measure_summary  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    home = os.environ.get("SPARK_HOME")
    if home and not glob.glob(os.path.join(home, "jars", f"spark-core_*-{pyspark.__version__}.jar")):
        os.environ.pop("SPARK_HOME")
    for var in ("PYSPARK_DRIVER_PYTHON", "PYSPARK_DRIVER_PYTHON_OPTS"):
        os.environ.pop(var, None)
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").appName("sparkcheck-measure")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4").getOrCreate())
    yield session
    session.stop()


@pytest.fixture(autouse=True)
def clean():
    impact.reset_measurements()


@pytest.fixture()
def any_speed(monkeypatch):
    """Small test data finishes quickly; look at the results logic only."""
    monkeypatch.setattr(impact, "MIN_SECONDS", 0.0)


def same(spark, a, b, **kw):
    """Compare two DataFrames the way measure() does: True = same, False = differ."""
    m = measure(lambda: a, lambda: b, runs=2, progress=False, **kw)
    return m.verdict != "results_differ", m


def df(spark, rows, schema):
    return spark.createDataFrame(rows, schema)


def test_same_rows_in_another_order_with_nulls(spark):
    s = "a STRING, b STRING, n INT"
    rows = [("x", None, 1), (None, "x", 1), ("x", None, 1), ("é", "", None)]
    assert same(spark, df(spark, rows, s), df(spark, rows[::-1], s))[0]


@pytest.mark.parametrize("changed", [
    [("x", None, 1), ("x", None, 1), ("x", None, 1), ("é", "", None)],        # null moved to the other column
    [("x", None, 1), (None, "x", 1), ("é", "", None)],                        # a duplicate row lost
    [("x", None, 1), (None, "x", 1), ("x", None, 1), ("é", None, None)],      # empty string became null
    [("x", None, 1), (None, "x", 1), (None, "x", 1), ("é", "", None)],        # same rows, other counts
])
def test_changed_rows_are_caught(spark, changed):
    s = "a STRING, b STRING, n INT"
    rows = [("x", None, 1), (None, "x", 1), ("x", None, 1), ("é", "", None)]
    ok, m = same(spark, df(spark, rows, s), df(spark, changed, s))
    assert not ok, m


def test_rounding_noise_is_accepted_but_real_float_changes_are_not(spark):
    s = "k INT, v DOUBLE"
    base = [(1, 0.1 + 0.2), (2, 1e9), (3, float("nan")), (4, None), (5, -0.0), (1, 5.0)]
    noise = [(1, 0.3), (2, 1e9 + 1e-6), (3, float("nan")), (4, None), (5, 0.0), (1, 5.0)]
    assert same(spark, df(spark, base, s), df(spark, noise, s))[0]
    for changed in ([(1, 0.31)] + base[1:], base[:3] + [(4, 0.0)] + base[4:],
                    [(1, 1e9), (2, 0.1 + 0.2)] + base[2:]):      # last: values swapped between keys
        assert not same(spark, df(spark, base, s), df(spark, changed, s))[0]


def test_column_changes_are_named(spark):
    ok, m = same(spark, spark.range(5), spark.range(5).selectExpr("id", "id AS extra"))
    assert not ok and "extra" in m.reason
    ok, m = same(spark, spark.range(5), spark.range(5).selectExpr("CAST(id AS INT) AS id"))
    assert not ok and "bigint -> int" in m.reason


def test_list_order_ignored_and_map_columns_reported(spark):
    a = spark.sql("SELECT 1 AS k, array(1, 2, 3) AS xs, map('a', 1) AS m")
    b = spark.sql("SELECT 1 AS k, array(3, 1, 2) AS xs, map('a', 1) AS m")
    ok, m = same(spark, a, b)
    text = str(m)
    assert ok and "inside lists was ignored" in text and "Not compared (map or variant type): m" in text


def test_random_results_are_inconclusive_not_a_false_positive(spark):
    from pyspark.sql import functions as F

    f = lambda: spark.range(100).withColumn("r", F.expr("uuid()"))  # noqa: E731
    m = measure(f, f, progress=False)
    assert m.verdict == "inconclusive" and "different result each time" in m.reason
    assert measure_summary().decided == 0


def test_failures(spark):
    good, bad = (lambda: spark.range(3)), (lambda: spark.range(3).select("nope"))
    assert measure(good, bad, progress=False).verdict == "failed"
    m = measure(bad, good, progress=False)
    assert m.verdict == "inconclusive" and "original fails" in m.reason and "nope" in m.reason

    def runs_out_of_memory():
        raise RuntimeError("java.lang.OutOfMemoryError: Java heap space")
    m = measure(runs_out_of_memory, good, progress=False)
    assert m.verdict == "confirmed" and "OutOfMemoryError" in m.reason
    impact.reset_measurements()
    assert measure(bad, bad, progress=False).verdict == "inconclusive"
    assert measure(lambda: spark.range(0), lambda: spark.range(0), progress=False).verdict == "inconclusive"
    from pyspark.sql import functions as F
    with pytest.raises(TypeError):
        measure(lambda: F.col("a"), lambda: F.col("a"), progress=False)


def notebook_cell(code, rule, spark, **names):
    """Analyze `code`, then run the generated measure cell exactly as a user would."""
    header = "from pyspark.sql import functions as F\nfrom pyspark.sql.functions import udf\n"
    [text] = [f["measure"] for f in api.analyze_cells([header, code], complexity=False)["findings"] if f["rule"] == rule]
    ns = {"spark": spark, **names}
    exec(header, ns)  # noqa: S102
    exec(code.split("\nout")[0] if code.startswith("@") else "", ns)  # noqa: S102 - the UDF definition
    body, call = text.split("\nmeasure(", 1)
    exec(body, ns)  # noqa: S102
    return eval("measure(" + call.replace("sample=0.1", "sample=None"), ns)  # noqa: S307


def test_spk022_cell_confirms_and_reads_shuffle(spark):
    orders = spark.range(3_000_000).selectExpr("id % 1000 AS customer_id", "CAST(id % 97 AS DOUBLE) / 7 AS amount",
                                               "repeat(uuid(), 2) AS note", "uuid() AS ref")
    customers = spark.range(1000).selectExpr("id AS customer_id", "uuid() AS name")
    old = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    try:
        m = notebook_cell("out = orders.join(customers, 'customer_id').groupBy('customer_id')"
                          ".agg(F.sum('amount').alias('total'))", "SPK022", spark, orders=orders, customers=customers)
    finally:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", old)
    print(m)
    assert m.verdict == "confirmed", m
    assert m.after[0].shuffle < 0.2 * m.before[0].shuffle
    assert "customers: one row per customer_id" in str(m) and "1,000 rows" in str(m)
    assert "sparkcheck measure" != spark.sparkContext.getLocalProperty("spark.job.description")


def test_spk022_cell_catches_duplicate_keys(spark, any_speed):
    orders = df(spark, [(1, 10.0), (1, 5.0), (2, 1.0), (None, 3.0)], "k INT, x DOUBLE")
    dup = df(spark, [(1,), (1,), (2,)], "k INT")
    m = notebook_cell("out = orders.join(dup, 'k').groupBy('k').agg(F.sum('x').alias('s'))", "SPK022", spark,
                      orders=orders, dup=dup)
    text = str(m)
    assert m.verdict == "results_differ"
    assert "more than once" in text and "1 of 4 rows have a null k" in text
    assert m.summary.false_positive_rate == 1.0


def test_skew_is_reported(spark):
    skewed = spark.range(10_000).selectExpr("CASE WHEN id < 5000 THEN 0 ELSE id END AS k")
    [_, skew] = impact._key_checks("t", skewed, ["k"], False)
    assert skew.ok is False and "50% of the rows" in skew.text


def test_spk003_cell_replaces_the_udf(spark):
    people = spark.range(400_000).selectExpr("concat('  name ', id) AS name")
    m = notebook_cell("@udf('string')\ndef up(x):\n    return x.upper()\nout = people.withColumn('name', up('name'))",
                      "SPK003", spark, people=people)
    print(m)
    assert m.verdict in {"confirmed", "inconclusive"} and "Same result: 400,000 rows" in str(m)
    assert m.speedup > 1


def test_spk005_and_spk026_cells(spark, any_speed):
    spark.range(1000).selectExpr("id", "concat('c', id % 3) AS c").createOrReplaceTempView("sc_t")
    m = notebook_cell("if big.count() > 0:\n    pass", "SPK005", spark, big=spark.range(1000))
    assert "Same result: True" in str(m)
    m = notebook_cell("out = spark.sql(f\"SELECT * FROM sc_t WHERE c = '{c}'\")", "SPK026", spark, c="c1")
    assert m.verdict == "safe" and m.summary.counts["safe"] == 1 and m.summary.decided == 1  # only SPK005 counts


def block_cell(code, rule, ns, fill=(), sample=None):
    """Run the notebook code's definitions, then the generated cell with its markers filled in."""
    header = "from pyspark.sql import functions as F, Window\nfrom pyspark import StorageLevel\n"
    [text] = [f["measure"] for f in api.analyze_cells([header, code])["findings"] if f["rule"] == rule][:1]
    exec(header, ns)  # noqa: S102
    for marker, value in fill:
        import re
        text = re.sub(rf"sparkcheck\.todo\('FILL IN: {marker}[^']*'\)", lambda _: value, text)  # noqa: B023
    body, call = text.rsplit("\nsparkcheck.measure(", 1)
    exec(body, ns)  # noqa: S102
    return eval("sparkcheck.measure(" + call.replace("sample=0.1", f"sample={sample}"), ns)  # noqa: S307


def test_cache_of_one_version_does_not_help_the_other(spark, any_speed):
    """SPK012: only the cached version may read from the cache, and nothing stays cached afterwards."""
    code = "big = base.selectExpr('id % 1000 AS k', 'uuid() AS u').groupBy('k').count()\nn = big.count()\nrows = big.collect()"
    held = lambda: spark.sparkContext._jsc.sc().getRDDStorageInfo()  # noqa: E731
    before = len(held())
    m = block_cell(code, "SPK012", {"spark": spark, "base": spark.range(1_500_000)})
    assert m.after[-1].shuffle < 0.7 * m.before[-1].shuffle, m       # too quick here to judge by time
    assert m.before[-1].cached == 0 and len(held()) == before


def test_notebooks_own_cache_survives(spark, any_speed):
    mine = spark.range(1000).selectExpr("id * 2 AS x").cache()
    mine.count()
    measure(lambda d: d.cache(), lambda d: d.cache(), inputs={"d": mine}, runs=2, progress=False)
    assert mine.is_cached and mine.storageLevel.useMemory
    mine.unpersist()


def test_unpersist_shows_the_memory_it_frees(spark, any_speed):
    code = "wide = base.selectExpr('id', 'uuid() AS u')\nwide.persist()\nn = wide.count()"
    m = block_cell(code, "SPK011", {"spark": spark, "base": spark.range(400_000)})
    assert m.verdict == "confirmed" and "in the cache instead of" in m.reason, m


def test_writes_are_replaced_and_still_compared(spark, any_speed, tmp_path):
    out = tmp_path / "out"
    code = f"base.orderBy('id').write.mode('overwrite').parquet({str(out)!r})"
    m = block_cell(code, "SPK013", {"spark": spark, "base": spark.range(1000)})
    assert "Same result: 1,000 rows" in str(m) and not out.exists()
    m = measure(lambda: impact.run(spark.range(5)), lambda: impact.run(spark.range(6)), progress=False)
    assert m.verdict == "results_differ"


def test_rdd_results(spark, any_speed):
    pairs = spark.sparkContext.parallelize([(i % 7, i / 3) for i in range(5000)], 4)
    m = block_cell("r = pairs.groupByKey().mapValues(sum)", "SPK010", {"spark": spark, "pairs": pairs})
    assert "Same result: 7 items" in str(m), m       # float sums in another order still match
    m = measure(lambda: pairs, lambda: pairs.filter(lambda kv: kv[0]), progress=False)
    assert m.verdict == "results_differ"
    m = block_cell("def f(it):\n    return [x for x in it]\nr = pairs.mapPartitions(f)", "SPK023",
                   {"spark": spark, "pairs": pairs})
    assert m.verdict in {"safe", "confirmed", "slower", "inconclusive"} and "Same result: 5,000 items" in str(m)


def test_different_on_purpose_is_not_a_false_positive(spark, any_speed):
    m = block_cell("rows = base.collect()", "SPK001", {"spark": spark, "base": spark.range(50_000)})
    assert m.verdict == "trade_off" and "at most 1,000 rows" in m.reason and m.summary.decided == 0
    m = block_cell("w = Window.orderBy('id')\nr = base.withColumn('n', F.row_number().over(w))", "SPK008",
                   {"spark": spark, "base": spark.range(1000)}, [("the column to partition by", "F.col('id') % 10")])
    assert m.verdict == "trade_off"


def test_settings_apply_to_one_version_and_are_restored(spark, any_speed):
    seen = []
    key = "spark.sql.shuffle.partitions"
    old = spark.conf.get(key)
    look = lambda side: (seen.append((side, spark.conf.get(key))), 1)[1]  # noqa: E731
    measure(lambda: look("a"), lambda: look("b"), before_conf={key: "3"}, after_conf={key: "9"}, runs=2, progress=False)
    assert set(seen) == {("a", "3"), ("b", "9")} and spark.conf.get(key) == old


def test_errors_name_the_real_cause(spark):
    from pyspark.sql.functions import udf
    up = udf(lambda x: x.upper(), "string")
    data = spark.sql("SELECT CAST(NULL AS STRING) AS s")
    m = measure(lambda: data.select(up("s")), lambda: data, progress=False)
    assert "NoneType" in m.reason and "PythonException" not in m.reason, m


def test_growing_loop_starts_fresh_each_run(spark, any_speed):
    code = "out = base\nfor i in range(12):\n    out = out.union(base)"
    m = block_cell(code, "SPK017", {"spark": spark, "base": spark.range(10)})
    assert "Same result: 130 rows" in str(m), m


def test_sampling_uses_the_first_dataframe(spark, any_speed):
    m = measure(lambda t: t, lambda t: t, inputs={"t": spark.range(10_000)}, sample=0.1, progress=False)
    rows = int(str(m).split("Same result: ")[1].split(" rows")[0].replace(",", ""))
    assert 800 < rows < 1200 and "10% sample" in str(m)


def test_works_when_spark_metrics_are_hidden(spark, any_speed, monkeypatch):
    monkeypatch.setattr(impact, "_spark_context", lambda: None)
    m = measure(lambda: spark.range(10), lambda: spark.range(10), progress=False)
    assert "only time was measured" in str(m) and m.before[0].shuffle is None
