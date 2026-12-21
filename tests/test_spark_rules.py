import textwrap

import pytest

from sparkcheck.analyzer import Options, analyze_text

SPARK_ONLY = Options(complexity=False)
HEADER = "from pyspark.sql import functions as F\n"


def rules(src: str, opts: Options = SPARK_ONLY, header: str = HEADER) -> list[str]:
    report = analyze_text(header + textwrap.dedent(src), opts=opts)
    return [f.rule for f in report.findings]


@pytest.mark.parametrize("src, code", [
    ("rows = df.collect()", "SPK001"),
    ("pdf = df.toPandas()", "SPK002"),
    ("f = F.udf(lambda x: x, 'string')", "SPK003"),
    ("spark.udf.register('f', lambda x: x)", "SPK003"),
    ("for c in cols:\n    df = df.withColumn(c, F.lit(1))", "SPK004"),
    ("if df.count() > 0:\n    pass", "SPK005"),
    ("if df.count() == 0:\n    pass", "SPK005"),
    ("if not df.count():\n    pass", "SPK005"),
    ("df = spark.read.csv('p', inferSchema=True)", "SPK006"),
    ("df = spark.read.option('inferSchema', 'true').csv('p')", "SPK006"),
    ("df.repartition(1).write.parquet('p')", "SPK007"),
    ("df.coalesce(1)", "SPK007"),
    ("w = Window.orderBy('t')", "SPK008"),
    ("a.crossJoin(b)", "SPK009"),
    ("a.join(b, on='k', how='cross')", "SPK009"),
    ("rdd.groupByKey()", "SPK010"),
    ("df.orderBy('x').write.parquet('p')", "SPK013"),
    ("df.rdd.map(lambda r: r)", "SPK014"),
    ("m = pairs.collectAsMap()", "SPK001"),
    ("df.groupBy('k').agg(F.collect_list('v'))", "SPK015"),
    ("df.groupBy('k').agg(F.collect_set('v').alias('vs'))", "SPK015"),
    ("w = Window.partitionBy('k')\ndf.withColumn('vs', F.collect_list('v').over(w))", "SPK015"),
    ("b = sc.broadcast(df.collect())", "SPK016"),
    ("rows = df.toPandas()\nb = spark.sparkContext.broadcast(rows)", "SPK016"),
    ("for p in paths:\n    df = df.union(spark.read.parquet(p))", "SPK017"),
    ("for i in range(100):\n    df = df.join(upd, 'id')", "SPK017"),
    ("while changed:\n    df = df.unionByName(more)", "SPK017"),
    ("spark.conf.set('spark.executor.memory', '16g')", "SPK018"),
    ("spark.conf.set('spark.driver.memory', '8g')", "SPK018"),
    ("SparkSession.builder.config('spark.driver.maxResultSize', '0')", "SPK018"),
    ("spark.conf.set('spark.sql.autoBroadcastJoinThreshold', '2g')", "SPK018"),
    ("spark.conf.set('spark.sql.adaptive.enabled', 'false')", "SPK018"),
    ("spark.conf.set('spark.sql.execution.arrow.maxRecordsPerBatch', 1000000)", "SPK018"),
    ("spark.conf.set('spark.sql.shuffle.partitions', 2)", "SPK018"),
    ("df.groupBy('k').applyInPandas(f, schema=s)", "SPK019"),
    ("df.groupBy('k').apply(f)", "SPK019"),
    ("df.persist(StorageLevel.MEMORY_ONLY)", "SPK020"),
])
def test_rule_fires(src, code):
    assert code in rules(src)


@pytest.mark.parametrize("src", [
    "rows = df.limit(10).collect(5)",            # collect with args is not DataFrame.collect
    "n = items.count('x')",                      # list.count(value)
    "if df.count() > 100:\n    pass",            # real threshold, not an emptiness test
    "df.repartition(200)",
    "w = Window.partitionBy('k').orderBy('t')",
    "df = df.withColumn('a', F.lit(1))",         # not in a loop
    "a.join(b, on='k', how='left')",
    "rdd.reduceByKey(lambda a, b: a + b)",
    "df.sortWithinPartitions('x').write.parquet('p')",
    "spark.read.csv('p', inferSchema=False)",
])
def test_rule_does_not_fire(src):
    assert rules(src) == []


@pytest.mark.parametrize("src", [
    # bounded window frame: a handful of values per row
    "w = Window.partitionBy('k').orderBy('t').rowsBetween(-3, 0)\ndf.withColumn('l', F.collect_list('v').over(w))",
    # broadcasting a literal / small driver-side constant
    "b = sc.broadcast({'a': 1})",
    # a few joins over a short literal list
    "for d in [dim_a, dim_b, dim_c]:\n    df = df.join(d, 'id')",
    "for i in range(3):\n    df = df.union(extra)",
    # the result is a different variable: no growing lineage
    "for p in paths:\n    part = base.union(spark.read.parquet(p))\n    part.write.parquet(p + '_out')",
    # settings that are fine
    "spark.conf.set('spark.sql.shuffle.partitions', 400)",
    "spark.conf.set('spark.sql.autoBroadcastJoinThreshold', '50m')",
    "spark.conf.set('spark.sql.autoBroadcastJoinThreshold', -1)",
    "spark.conf.set('spark.sql.adaptive.enabled', 'true')",
    "SparkSession.builder.config('spark.executor.memory', '16g').getOrCreate()",
    "conf = SparkConf().set('spark.executor.memory', '16g')",
    "SparkSession.builder.config('spark.driver.maxResultSize', '4g')",
    # pandas, not Spark
    "pdf.groupby('k').apply(f)",
    "df.persist(StorageLevel.MEMORY_AND_DISK)",
    "df.persist()",
])
def test_memory_rules_quiet(src):
    found = [r for r in rules(src) if r in {"SPK015", "SPK016", "SPK017", "SPK018", "SPK019", "SPK020"}]
    assert found == []


def test_memory_suggestions_use_the_code():
    from sparkcheck.analyzer import analyze_text

    def find(src, rule):
        report = analyze_text(HEADER + textwrap.dedent(src), opts=SPARK_ONLY)
        return next(f for f in report.findings if f.rule == rule)

    f = find("per_user = events.groupBy('user_id', 'day').agg(F.collect_list('page'))", "SPK015")
    assert "Window.partitionBy('user_id', 'day')" in f.code and "events.withColumn" in f.code

    f = find("rows = spark.table('countries').collect()\nb = sc.broadcast(rows)", "SPK016")
    assert "small = spark.table('countries')" in f.code

    f = find("for p in paths:\n    df = df.union(spark.read.parquet(p))", "SPK017")
    assert "df = spark.read.parquet(*paths)" in f.code and "df.localCheckpoint()" in f.code

    f = find("df.persist(StorageLevel.MEMORY_ONLY_2)", "SPK020")
    assert "+df.persist(StorageLevel.MEMORY_AND_DISK_2)" in f.diff

    # two settings in one builder chain are two findings, each with only its own .config(...)
    report = analyze_text(HEADER + "s = (SparkSession.builder\n  .config('spark.driver.maxResultSize', '0')\n"
                          "  .config('spark.sql.adaptive.enabled', 'false').getOrCreate())", opts=SPARK_ONLY)
    codes = [f.code for f in report.findings if f.rule == "SPK018"]
    assert codes == [".config('spark.driver.maxResultSize', '4g')   # keep a limit (default 1g) and collect less",
                     ".config('spark.sql.adaptive.enabled', 'true')   # the default since Spark 3.2"]


def test_parse_size():
    from sparkcheck.spark_rules import parse_size
    assert parse_size("10m") == 10 * 1024 ** 2
    assert parse_size("2GB") == 2 * 1024 ** 3
    assert parse_size(10485760) == 10485760
    assert parse_size("-1") == -1
    assert parse_size("lots") is None and parse_size(True) is None


def test_udf_decorator():
    src = """
    from pyspark.sql.functions import udf

    @udf
    def f(x):
        return x
    """
    assert "SPK003" in rules(src)


def test_pandas_udf_is_fine():
    src = """
    from pyspark.sql.functions import pandas_udf

    @pandas_udf("long")
    def f(s):
        return s + 1
    """
    assert "SPK003" not in rules(src)


def test_loop_over_collect_reported_once():
    found = rules("for r in df.collect():\n    print(r)")
    assert found.count("SPK001") == 1


def test_cache_without_unpersist():
    assert "SPK011" in rules("x = df.filter('a > 1').cache()\nx.show()")
    assert "SPK011" not in rules("x = df.cache()\nx.show()\nx.unpersist()")


def test_multiple_actions_without_cache():
    found = rules("df = spark.table('t')\ndf.show()\nprint(df.count())")
    assert "SPK012" in found
    assert "SPK012" not in rules("df = spark.table('t').cache()\ndf.show()\nprint(df.count())")


def test_actions_are_scoped_per_function():
    src = """
    def a(df):
        df.show()

    def b(df):
        df.show()
    """
    assert "SPK012" not in rules(src)


def test_non_spark_file_is_skipped_by_default():
    src = "rows = cursor.collect()\n"
    assert rules(src, header="") == []
    assert "SPK001" in rules(src, opts=Options(complexity=False, all_files=True), header="")


def test_databricks_style_spark_global_enables_rules():
    assert "SPK002" in rules("df = spark.table('t')\npdf = df.toPandas()", header="")


def test_inline_suppression():
    assert rules("rows = df.collect()  # sparkcheck: ignore[SPK001]") == []
    assert rules("rows = df.collect()  # sparkcheck: ignore") == []
    assert rules("rows = df.collect()  # sparkcheck: ignore[SPK002]") == ["SPK001"]


def test_select_and_ignore():
    src = "a.collect()\nb.toPandas()"
    assert rules(src, Options(complexity=False, select={"SPK002"})) == ["SPK002"]
    assert rules(src, Options(complexity=False, ignore={"SPK001"})) == ["SPK002"]


def test_example_file_hits_every_spark_rule():
    from pathlib import Path
    from sparkcheck.analyzer import analyze_file

    path = Path(__file__).parent.parent / "examples" / "bad_spark_job.py"
    found = {f.rule for f in analyze_file(str(path), SPARK_ONLY).findings}
    expected = {f"SPK{n:03d}" for n in range(1, 21)}
    assert expected <= found, f"missing: {sorted(expected - found)}"


# ------------------------------------------------------------------------------------------
# Techniques from High Performance Spark (SPK021-SPK026)
# ------------------------------------------------------------------------------------------

PRACTICE = {"SPK021", "SPK022", "SPK023", "SPK024", "SPK025", "SPK026"}


def practice(src):
    return [r for r in rules(src) if r in PRACTICE]


@pytest.mark.parametrize("src, code", [
    ("r = a.join(b, a.ts >= b.start)", "SPK021"),
    ("r = a.join(b, (a.ts >= b.s) & (a.ts < b.e), 'left')", "SPK021"),
    ("r = a.join(b, my_udf(a.x, b.y))", "SPK021"),
    ("r = a.join(b, a.name.contains(b.word))", "SPK021"),
    ("r = a.join(b, on=F.levenshtein(a.n, b.n) < 3)", "SPK021"),
    ("r = a.join(b, 'id').groupBy('id').agg(F.sum('x'))", "SPK022"),
    ("r = a.join(b, ['id', 'day'], 'left').groupBy('day', 'id').agg(F.max('x'))", "SPK022"),
    ("def f(it):\n    return [x * 2 for x in it]\nr = rdd.mapPartitions(f)", "SPK023"),
    ("def f(it):\n    rows = list(it)\n    return iter(rows)\nr = rdd.mapPartitions(f)", "SPK023"),
    ("def f(it):\n    out = []\n    for x in it:\n        out.append(x)\n    return out\nr = rdd.mapPartitions(f)", "SPK023"),
    ("def f(batches):\n    return [pd.concat(list(batches))]\nr = df.mapInPandas(f, df.schema)", "SPK023"),
    ("@udf('double')\ndef s(x):\n    m = joblib.load('m.pkl')\n    return m.predict(x)", "SPK024"),
    ("@pandas_udf('double')\ndef s(x: pd.Series) -> pd.Series:\n    m = mlflow.pyfunc.load_model('u')\n    return x", "SPK024"),
    ("def save(r):\n    c = psycopg2.connect('db')\n    c.close()\ndf.rdd.foreach(save)", "SPK024"),
    ("r = df.rdd.map(lambda r: requests.get(r.url).text)", "SPK024"),
    ("f = udf(lambda x: boto3.client('s3').head_object(Bucket='b', Key=x))", "SPK024"),
    ("r = pairs.aggregateByKey([], lambda a, v: a + [v], lambda a, b: a + b)", "SPK025"),
    ("r = pairs.combineByKey(lambda v: [v], lambda a, v: a + [v], lambda a, b: a + b)", "SPK025"),
    ("r = pairs.foldByKey([], lambda a, b: a + b)", "SPK025"),
    ("r = rdd.map(lambda x: (x.k, [x.v])).reduceByKey(lambda a, b: a + b)", "SPK025"),
    ("r = spark.sql(f\"SELECT * FROM t WHERE id = {i}\")", "SPK026"),
    ("r = spark.sql(\"SELECT * FROM t WHERE id = {}\".format(i))", "SPK026"),
    ("r = spark.sql(\"SELECT * FROM t WHERE id = %s\" % i)", "SPK026"),
    ("r = spark.sql(\"SELECT * FROM \" + table)", "SPK026"),
])
def test_practice_rules_fire(src, code):
    assert code in practice(src)


@pytest.mark.parametrize("src", [
    "r = a.join(b, a.id == b.id)",
    "r = a.join(b, (a.id == b.id) & (a.ts >= b.start))",
    "r = a.join(b, a.id.eqNullSafe(b.id))",
    "r = a.join(b, 'id')",
    "r = a.join(b, ['id', 'day'], 'left')",
    "r = a.join(b, cond)",
    "r = a.join(b, 'id').groupBy('country').agg(F.sum('x'))",
    "r = a.groupBy('id').agg(F.sum('x')).join(b, 'id')",
    "def f(it):\n    for x in it:\n        yield x * 2\nr = rdd.mapPartitions(f)",
    "def f(it):\n    return (x * 2 for x in it)\nr = rdd.mapPartitions(f)",
    "def f(batches):\n    for b in batches:\n        yield b[b.x > 0]\nr = df.mapInPandas(f, df.schema)",
    "def f(rows):\n    c = psycopg2.connect('db')\n    for r in rows:\n        pass\ndf.rdd.foreachPartition(f)",
    "@pandas_udf('double')\ndef s(it: Iterator[pd.Series]) -> Iterator[pd.Series]:\n    m = joblib.load('m')\n"
    "    for x in it:\n        yield x",
    "@udf('string')\ndef up(x):\n    return x.upper()",
    "r = pairs.reduceByKey(lambda a, b: a + b)",
    "r = pairs.aggregateByKey(0, lambda a, v: a + v, lambda a, b: a + b)",
    "r = spark.sql('SELECT * FROM t WHERE id = :id', args={'id': i})",
    "r = spark.sql('SELECT 1')",
    "r = db.sql(f\"SELECT {x}\")",
])
def test_practice_rules_quiet(src):
    assert practice(src) == []


@pytest.mark.parametrize("query, expected", [
    ("f\"SELECT * FROM users WHERE country = '{country}'\"",
     "spark.sql(\"SELECT * FROM users WHERE country = :country\", args={\"country\": country})"),
    ("f\"SELECT * FROM {table} WHERE id = {user.id} AND d >= '{start}'\"",
     "spark.sql(\"SELECT * FROM IDENTIFIER(:table) WHERE id = :id AND d >= :start\", "
     "args={\"table\": table, \"id\": user.id, \"start\": start})"),
    ("f\"SELECT * FROM t WHERE a = {x} OR b = {x} LIMIT {n}\"",
     "spark.sql(\"SELECT * FROM t WHERE a = :x OR b = :x LIMIT :n\", args={\"x\": x, \"n\": n})"),
])
def test_sql_parameter_rewrite(query, expected):
    from sparkcheck.analyzer import analyze_text
    f = next(f for f in analyze_text(HEADER + f"r = spark.sql({query})\n", opts=SPARK_ONLY).findings
             if f.rule == "SPK026")
    assert f.diff.splitlines()[1].replace("'", '"') == "+r = " + expected   # quotes follow the file


@pytest.mark.parametrize("query", [
    "f\"SELECT * FROM t WHERE name LIKE '%{x}%'\"",     # part of a bigger literal
    "f\"SELECT {cols} FROM t\"",                        # a column list
    "f\"SELECT * FROM t WHERE x = {v:.2f}\"",           # format spec
])
def test_sql_without_safe_rewrite_gets_advice_only(query):
    from sparkcheck.analyzer import analyze_text
    f = next(f for f in analyze_text(HEADER + f"r = spark.sql({query})\n", opts=SPARK_ONLY).findings
             if f.rule == "SPK026")
    assert not f.edits and "IDENTIFIER(:table)" in f.code


def test_list_comprehension_partition_becomes_generator():
    from sparkcheck.analyzer import analyze_text
    src = "def f(it):\n    return [x * 2 for x in it]\nr = rdd.mapPartitions(f)\n"
    f = next(f for f in analyze_text(HEADER + src, opts=SPARK_ONLY).findings if f.rule == "SPK023")
    assert "+    return (x * 2 for x in it)" in f.diff


def test_book_examples_hit_each_new_rule_once_per_slow_block():
    from pathlib import Path
    from sparkcheck.analyzer import analyze_file

    path = Path(__file__).parent.parent / "examples" / "high_performance_spark.py"
    found = [(f.rule, f.line) for f in analyze_file(str(path), SPARK_ONLY).findings]
    by_rule = {}
    for rule, line in found:
        by_rule.setdefault(rule, []).append(line)
    for rule, count in {"SPK021": 1, "SPK022": 1, "SPK023": 1, "SPK024": 2, "SPK025": 1, "SPK026": 1,
                        "SPK015": 1}.items():
        assert len(by_rule.get(rule, [])) == count, (rule, by_rule.get(rule))
