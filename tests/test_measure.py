"""Measure cells (text generation) and verdict rules. No Spark needed; see test_measure_spark.py for that."""

import ast

import pytest

from sparkcheck import api, impact
from sparkcheck.impact import Run, _judge

HEADER = "from pyspark.sql import functions as F\nfrom pyspark.sql.functions import udf\n"
UDF = "@udf('string')\ndef up(x):\n    return x.upper()\n"


def cell(code, rule):
    found = api.analyze_source(HEADER + code, complexity=False)["findings"]
    match = [f for f in found if f["rule"] == rule]
    assert match, f"{rule} not reported"
    return match[0]["measure"]


@pytest.mark.parametrize("rule, code, before, after", [
    ("SPK003", UDF + "out = df.withColumn('b', up('a'))", "up('a')", "F.upper"),
    ("SPK003", UDF + "df.withColumn('b', up('a')).write.parquet('x')", "up('a')", "F.upper"),
    ("SPK003", UDF + "display(df.select(up('a')))", "df.select(up('a'))", "F.upper"),
    ("SPK005", "if df.count() > 0:\n    pass", "df.count() > 0", "not df.isEmpty()"),
    ("SPK022", "r = a.join(b, 'k').groupBy('k').agg(F.sum('x'))", "a.join(b, 'k')", "b.select('k')"),
    ("SPK026", "r = spark.sql(f\"SELECT * FROM t WHERE c = '{c}'\")", "{c}", ":c"),
])
def test_cell_has_both_versions_and_is_valid_python(rule, code, before, after):
    text = cell(code, rule)
    ast.parse(text)
    first, second = text.split("after=lambda")
    assert before in first and after in second
    assert "write" not in text and "display" not in text


def full(code, rule):
    found = api.analyze_source(HEADER + code)["findings"]
    return next(f for f in found if f["rule"] == rule)


@pytest.mark.parametrize("rule, code, before, after, todos", [
    ("SPK001", "rows = df.collect()", "df.collect()", "df.limit(1000).collect()", 0),
    ("SPK003", UDF + "for t in ts:\n    out = df.withColumn('b', up('a'))", "up('a')", "F.upper", 0),
    ("SPK003", UDF + "out = df.cache().withColumn('b', up('a'))", "up('a')", "F.upper", 0),
    ("SPK003", UDF + "def job(d):\n    return d.withColumn('b', up('a'))\nout = job(df)", "up('a')", "F.upper", 0),
    ("SPK004", "for c in cols:\n    df = df.withColumn(c, F.col(c) + 1)", "for c in cols", "withColumns", 0),
    ("SPK007", "df.coalesce(1).write.parquet('x')", "run(df.coalesce(1))", "run(df)", 0),
    ("SPK008", "w = Window.orderBy('a')\nr = df.withColumn('n', F.row_number().over(w))", "Window.orderBy", "todo(", 1),
    ("SPK009", "r = a.crossJoin(b)", "a.crossJoin(b)", "a.join(b, on=", 1),
    ("SPK012", "df = spark.table('t').filter('x > 1')\nn = df.count()\nm = df.first()", "n = df.count()", ".cache()", 0),
    ("SPK013", "df.orderBy('a').write.saveAsTable('t')", "run(df.orderBy('a'))", "sortWithinPartitions", 0),
    ("SPK017", "out = spark.table('t0')\nfor t in ts:\n    out = out.union(spark.table(t))", "out.union", "localCheckpoint", 0),
    ("SPK023", "def f(it):\n    return [x for x in it]\nr = rdd.mapPartitions(f)", "[x for x", "(x for x", 0),
    ("PERF001", "seen = []\nfor i in ids:\n    if i in seen:\n        pass\n    seen.append(i)", "seen = []", "todo(", 1),
])
def test_any_rule_gets_a_cell_built_from_the_users_code(rule, code, before, after, todos):
    f = full(code, rule)
    text = f["measure"]
    ast.parse(text)
    first, second = text.split("def _after(")
    assert before in first and after in second, text
    assert f["measure_todo"] == todos and f["measure_reason"] == ""
    assert ".write" not in text


def test_sampling_follows_an_alias():
    text = full("out = df\nfor c in cols:\n    out = out.withColumn(c, F.col(c) + 1)", "SPK004")["measure"]
    assert "def _before(df):" in text and "sample=0.1" in text


def test_every_example_finding_has_a_cell_or_a_reason():
    from pathlib import Path
    rules = set()
    for p in (Path(__file__).parent.parent / "examples").glob("*.py"):
        for f in api.analyze_source(p.read_text())["findings"]:
            assert bool(f["measure"]) != bool(f["measure_reason"]), f
            if f["measure"]:
                ast.parse(f["measure"])
                rules.add(f["rule"])
    assert len([r for r in rules if r.startswith("SPK")]) >= 25


@pytest.mark.parametrize("code, rule", [
    ("spark.sql(f\"INSERT INTO t SELECT * FROM s WHERE c = '{c}'\")", "SPK026"),
    ("spark.sql(f\"WITH x AS (SELECT 1) DELETE FROM t WHERE c = '{c}'\")", "SPK026"),
    ("def f(r):\n    conn = psycopg2.connect('x')\ndf.rdd.foreach(f)", "SPK024"),
])
def test_code_that_changes_data_is_blocked_in_both_versions(code, rule):
    first, second = full(code, rule)["measure"].split("def _after(")
    assert "changes data" in first and "changes data" in second


def test_findings_without_anything_to_measure_say_why():
    f = full("spark.conf.set('spark.executor.memory', '4g')", "SPK018")
    assert f["measure"] is None and "one session" in f["measure_reason"]
    nested = "def g(a):\n" + "".join("    " * (i + 1) + f"if a > {i}:\n" for i in range(7)) + "    " * 8 + "return 1\n"
    f = next(x for x in api.analyze_source(nested)["findings"] if x["rule"].startswith("CPX"))
    assert f["measure"] is None and "readable" in f["measure_reason"]


def test_cell_not_filled_in_runs_nothing():
    ran = []

    def before():
        ran.append(1)

    def after():
        def inner():
            impact.todo("FILL IN: the join key")
        return inner()

    m = impact.measure(before, after, rule="SPK009")
    assert m.verdict == "not_ready" and "the join key" in m.reason and not ran
    assert impact.measure_summary().decided == 0


def test_plain_python_results():
    data = [3, 1, 2] * 50
    m = impact.measure(lambda xs: xs.sort() or xs, lambda xs: sorted(xs), inputs={"xs": data}, progress=False)
    assert "Same result: 150 items" in str(m) and data[:3] == [3, 1, 2]      # the user's list is untouched
    m = impact.measure(lambda: [1.0, 2.0], lambda: [2.0, 1.0 + 1e-15], progress=False)
    assert "different order" in str(m)
    assert impact.measure(lambda: {"a": 1}, lambda: {"a": 2}, progress=False).verdict == "results_differ"
    m = impact.measure(lambda: {"seen": [1, 2], "n": 1}, lambda: {"seen": {2, 1}, "n": 1}, progress=False)
    assert m.verdict == "inconclusive" and "one is a list" in str(m)
    m = impact.measure(lambda: {"a": 1, "b": 1}, lambda: {"b": 1}, progress=False)
    assert "only one version returns it: a" in str(m)
    assert "not compared" in str(impact.measure(lambda: None, lambda: None, progress=False))
    impact.reset_measurements()


def test_cell_warns_when_the_input_was_reassigned():
    assert "reassigns `df`" in cell(UDF + "df = df.withColumn('a', up('a'))", "SPK003")
    assert "reassigns" not in cell(UDF + "out = df.withColumn('a', up('a'))", "SPK003")


def runs(*seconds, shuffle=0):
    return [Run(s, shuffle, 0, 0) for s in seconds]


@pytest.mark.parametrize("before, after, rule, verdict", [
    (runs(10, 11, 10), runs(4, 5, 4), "SPK022", "confirmed"),
    (runs(4, 5, 4), runs(10, 11, 10), "SPK022", "slower"),
    (runs(10, 10.2, 10.1), runs(9.9, 10.1, 10), "SPK022", "no_gain"),
    (runs(10, 16, 7), runs(6, 12, 8), "SPK022", "inconclusive"),              # overlapping: noise
    (runs(0.30, 0.31, 0.30), runs(0.10, 0.11, 0.10), "SPK005", "inconclusive"),   # too fast to judge
    (runs(10, 10, 10, shuffle=10 ** 9), runs(10, 10, 10, shuffle=10 ** 8), "SPK022", "confirmed"),
    (runs(10, 10, 10), runs(10, 10, 10), "SPK026", "safe"),
    (runs(10, 10, 10), runs(10, 10, 10), "SPK023", "safe"),                   # memory protection: not a false positive
    (runs(4, 5, 4), runs(10, 11, 10), "SPK023", "slower"),
])
def test_verdicts(before, after, rule, verdict):
    assert _judge(before, after, rule, 0.10)[0] == verdict


def test_savings_threshold_follows_the_sample_size():
    before, after = runs(10, 10, 10, shuffle=3 * 10 ** 6), runs(10, 10, 10, shuffle=10 ** 5)
    assert _judge(before, after, "SPK010", 0.10)[0] == "no_gain"
    assert _judge(before, after, "SPK010", 0.10, sample=0.1)[0] == "confirmed"


def test_slower_median_is_mentioned_even_when_unsure():
    verdict, reason = _judge(runs(6, 6.6, 9.8), runs(9.3, 9.7, 16), "SPK017", 0.10)
    assert verdict == "safe" and "47% longer" in reason


def test_broadcast_cell_measures_the_job_that_uses_it():
    text = full("names = sc.broadcast(small.rdd.collectAsMap())\nr = df.rdd.map(lambda x: names.value[x[0]])", "SPK016")["measure"]
    assert "return r\n" in text and "return names" not in text and "10% of `df`" in text


def test_false_positive_rate_counts_only_decided_and_replaces_reruns():
    impact.reset_measurements()
    assert impact.measure_summary().false_positive_rate is None
    impact._history.update({("SPK022", "a"): ("confirmed", True), ("SPK003", "b"): ("no_gain", False),
                            ("SPK005", "c"): ("inconclusive", False), ("SPK026", "d"): ("safe", False)})
    s = impact.measure_summary()
    assert (s.not_confirmed, s.decided, s.false_positive_rate, s.sampled) == (1, 2, 0.5, 1)
    impact._history[("SPK003", "b")] = ("confirmed", False)   # measured again on more data
    assert impact.measure_summary().false_positive_rate == 0
    impact.reset_measurements()


def test_card_escapes_text():
    m = impact.Measurement("failed", "<script>alert(1)</script>", "SPK022", "<b>")
    assert "<script>" not in m._repr_html_() and "&lt;script&gt;" in m._repr_html_()


def test_arguments_are_checked():
    with pytest.raises(ValueError):
        impact.measure(lambda: 1, lambda: 1, runs=1)
    with pytest.raises(ValueError):
        impact.measure(lambda: 1, lambda: 1, sample=2)
