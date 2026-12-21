"""Code-specific suggestions: the -/+ previews and suggested code built from the analyzed source."""

import json
import textwrap

import pytest

from sparkcheck.analyzer import Options, analyze_text
from sparkcheck.cli import main

SPARK = Options(complexity=False)
HEADER = "from pyspark.sql import functions as F\n"


def src(s: str, header: str = HEADER) -> str:
    return header + textwrap.dedent(s).lstrip("\n")


def finding(s: str, rule: str, header: str = HEADER):
    hits = [f for f in analyze_text(src(s, header), opts=SPARK).findings if f.rule == rule]
    assert hits, f"{rule} not reported"
    return hits[0]


# -- SPK005 -------------------------------------------------------------------------------

@pytest.mark.parametrize("before, after", [
    ("if df.count() > 0:", "if not df.isEmpty():"),
    ("if df.count() != 0:", "if not df.isEmpty():"),
    ("if df.count() >= 1:", "if not df.isEmpty():"),
    ("if df.count() == 0:", "if df.isEmpty():"),
    ("if df.count() < 1:", "if df.isEmpty():"),
    ("if 0 < df.count():", "if not df.isEmpty():"),
    ("if 0 == df.count():", "if df.isEmpty():"),
    ("if df.count():", "if not df.isEmpty():"),
    ("if not df.count():", "if df.isEmpty():"),
    ("if df.filter('x > 1').count() > 0:", "if not df.filter('x > 1').isEmpty():"),
])
def test_emptiness_suggestion(before, after):
    f = finding(f"{before}\n    pass\n", "SPK005")
    assert f.diff == f"-{before}\n+{after}"


@pytest.mark.parametrize("cond", ["df.count() > 1", "df.count() >= 0", "df.count() == 5"])
def test_count_thresholds_are_not_emptiness_checks(cond):
    assert "SPK005" not in [f.rule for f in analyze_text(src(f"if {cond}:\n    pass\n"), opts=SPARK).findings]


# -- SPK003 UDF -> built-ins ----------------------------------------------------------------

UDF_HEADER = HEADER + "from pyspark.sql.functions import udf\n"


def test_udf_guarded_strip_upper():
    f = finding('''
        @udf("string")
        def norm(code):
            return code.strip().upper() if code else None

        df = df.withColumn("c", norm("country"))
    ''', "SPK003", header=UDF_HEADER)
    assert f.diff.splitlines()[1] == (
        '+df = df.withColumn("c", F.when(F.col("country").isNotNull() & (F.col("country") != ""), '
        'F.upper(F.regexp_replace(F.col("country"), r"(?U)^[\\s\\x1c-\\x1f]+|[\\s\\x1c-\\x1f]+\\z", ""))))')


def test_udf_numeric_with_cast_to_return_type():
    f = finding('''
        from pyspark.sql.types import IntegerType

        @F.udf(returnType=IntegerType())
        def bucket(x):
            return x // 10 * 10

        df.select(bucket(F.col("age")))
    ''', "SPK003")
    assert 'F.floor(F.col("age") / 10) * 10).cast("int")' in f.diff


def test_udf_if_elif_chain_and_fstring():
    f = finding('''
        @udf
        def label(score, name):
            """docstring is skipped"""
            if score >= 90:
                return f"{name}: A"
            elif score >= 50:
                return f"{name}: B"
            return "fail"

        df.select(label("score", "name"))
    ''', "SPK003", header=UDF_HEADER)
    name = 'F.coalesce(F.col("name").cast("string"), F.lit("None"))'  # f"{None}" == "None"
    assert (f'F.when(F.col("score") >= 90, F.concat({name}, F.lit(": A")))'
            f'.when(F.col("score") >= 50, F.concat({name}, F.lit(": B")))'
            '.otherwise(F.lit("fail"))') in f.diff
    assert "formatted by Spark" in f.suggestion  # the approximation is called out


def test_udf_assigned_from_lambda():
    f = finding('''
        clean = F.udf(lambda s: s.replace("-", "").lower())
        df.select(clean("phone"))
    ''', "SPK003")
    assert 'F.lower(F.regexp_replace(F.col("phone"), "\\\\-", ""))' in f.diff


def test_udf_slicing_and_len():
    f = finding('''
        @F.udf("int")
        def prefix_len(s):
            return len(s[:3])

        df.select(prefix_len("code"))
    ''', "SPK003")
    assert 'F.length(F.substring(F.col("code"), 1, 3)).cast("int")' in f.diff


@pytest.mark.parametrize("body, reason", [
    ("return s.title()", "initcap"),
    ("return round(s, 1)", "round(0.35, 1)"),
    ("t = 0\n    for x in s:\n        t += x\n    return t", "For"),
])
def test_untranslatable_udfs_suggest_pandas_udf(body, reason):
    f = finding(f"@F.udf\ndef f(s):\n    {body}\n\ndf.select(f('a'))\n", "SPK003")
    assert not f.diff and "pandas_udf" in f.code and reason in f.code


def test_udf_preview_includes_functions_import_when_missing():
    f = finding('''
        from pyspark.sql.functions import udf

        @udf
        def up(s):
            return s.upper()

        df.select(up("a"))
    ''', "SPK003", header="from pyspark.sql import SparkSession\n")
    assert "+from pyspark.sql import functions as F" in f.diff
    assert '+df.select(F.upper(F.col("a")))' in f.diff


# -- other rules ------------------------------------------------------------------------------

def test_with_column_loop_becomes_with_columns():
    f = finding('''
        for c in cols:
            df = df.withColumn(c + "_x", F.col(c) * 2)
    ''', "SPK004")
    assert f.diff.endswith('+df = df.withColumns({c + "_x": F.col(c) * 2 for c in cols})')


def test_with_column_loop_with_extra_statements_gets_template():
    f = finding('''
        for c in cols:
            print(c)
            df = df.withColumn(c, F.lit(1))
    ''', "SPK004")
    assert not f.diff and "withColumns(exprs)" in f.code


@pytest.mark.parametrize("agg, expected", [
    ("sum", "pairs.reduceByKey(lambda a, b: a + b)"),
    ("len", "pairs.mapValues(lambda _: 1).reduceByKey(lambda a, b: a + b)"),
    ("max", "pairs.reduceByKey(max)"),
])
def test_group_by_key(agg, expected):
    assert f"+t = {expected}" in finding(f"t = pairs.groupByKey().mapValues({agg})\n", "SPK010").diff


def test_unpersist_after_last_use():
    f = finding('''
        x = df.cache()
        x.show()
        print(x.count())
        y = 1
    ''', "SPK011")
    assert f.diff == "+x.unpersist()" and "after line 4" in f.code


def test_returned_cache_is_not_unpersisted():
    f = finding('''
        def load():
            x = spark.table("t").cache()
            x.count()
            return x
    ''', "SPK011")
    assert not f.diff and "caller" in f.code


def test_recompute_gets_cache_on_assignment():
    f = finding('''
        df = spark.table("t").filter("x > 1")
        df.show()
        df.write.parquet("p")
    ''', "SPK012")
    assert '+df = spark.table("t").filter("x > 1").cache()' in f.diff


def test_sort_before_write_and_rdd_select():
    assert '+df.sortWithinPartitions("k").write.parquet("p")' in \
        finding('df.orderBy("k").write.parquet("p")\n', "SPK013").diff
    assert "df.select('a', 'b')" in finding("df.rdd.map(lambda r: (r.a, r['b'])).collect()\n", "SPK014").code


def test_suggestions_use_real_names():
    assert 'Window.partitionBy("<key>").orderBy("ts")' in finding('w = Window.orderBy("ts")\n', "SPK008").code
    assert "orders.crossJoin(F.broadcast(dims))" in finding("orders.crossJoin(dims)\n", "SPK009").code
    assert "for row in joined.toLocalIterator():" in finding("for row in joined.collect():\n    pass\n", "SPK001").diff


def test_non_ascii_and_crlf_sources():
    text = HEADER.replace("\n", "\r\n") + 'name = "Bakı"; ok = df.count() > 0\r\n'
    f = next(x for x in analyze_text(text, opts=SPARK).findings if x.rule == "SPK005")
    assert f.diff.endswith('+name = "Bakı"; ok = not df.isEmpty()')


# -- the tool never writes ---------------------------------------------------------------------

def test_cli_never_modifies_files(tmp_path, capsys):
    p = tmp_path / "job.py"
    p.write_text(src("if df.count() > 0:\n    rows = df.collect()\n"))
    before = p.read_text()
    assert main(["check", str(p), "--color", "never"]) == 1
    out = capsys.readouterr().out
    assert "+if not df.isEmpty():" in out
    assert p.read_text() == before
    with pytest.raises(SystemExit):
        main(["spark", str(p), "--fix"])


def test_json_has_suggestions_but_no_edit_coordinates(tmp_path, capsys):
    p = tmp_path / "job.py"
    p.write_text(src("if df.count() > 0:\n    pass\n"))
    main(["spark", str(p), "--format", "json"])
    f = json.loads(capsys.readouterr().out)["files"][0]["findings"][0]
    assert f["diff"] == "-if df.count() > 0:\n+if not df.isEmpty():" and "edits" not in f
