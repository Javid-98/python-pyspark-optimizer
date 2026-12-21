import json
import os
import subprocess
import sys
from pathlib import Path

from sparkcheck.api import analyze_cells, analyze_source, handle

SRC = str(Path(__file__).parent.parent / "src")


def env(**extra):
    # Keep the inherited environment: on Windows, Python 3.10 and older can't start without SYSTEMROOT.
    return {**os.environ, "PYTHONPATH": SRC, **extra}


def test_cells_are_analyzed_together_and_mapped_back():
    cells = ["from pyspark.sql import functions as F\ndf = spark.table('t')", "%%sql\nSELECT 1", "rows = df.collect()"]
    out = analyze_cells(cells)
    hit = next(f for f in out["findings"] if f["rule"] == "SPK001")
    assert (hit["cell"], hit["line"], hit["col"]) == (3, 1, 7)
    assert all(f["cell"] != 2 for f in out["findings"])  # the SQL cell is skipped


def test_databricks_language_cells_are_skipped():
    cells = ["%md\n# title\ndf.collect()", "%python\ndf = spark.table('t')\ndf.toPandas()"]
    rules = {(f["cell"], f["rule"]) for f in analyze_cells(cells)["findings"]}
    assert (2, "SPK002") in rules and not any(c == 1 for c, _ in rules)


def test_columns_are_utf16_units():
    # "😀" is 4 bytes in UTF-8 but 2 UTF-16 code units; "ı" is 2 bytes / 1 unit
    out = analyze_source('import pyspark\ns = "😀ı"; rows = df.collect()\n', path="x.py")
    hit = next(f for f in out["findings"] if f["rule"] == "SPK001")
    line = 's = "😀ı"; rows = df.collect()'
    assert hit["col"] == len(line[:line.index("df")].encode("utf-16-le")) // 2


def test_ipynb_text_and_options():
    nb = {"cells": [{"cell_type": "code", "source": ["import pyspark\n", "df.toPandas()\n"]}]}
    out = analyze_source(json.dumps(nb), path="n.ipynb", complexity=False)
    assert [f["rule"] for f in out["findings"]] == ["SPK002"] and out["functions"] == []
    assert handle({"cells": ["df.collect()"], "options": {"all_files": True, "complexity": False,
                                                          "bogus": 1}})["findings"][0]["rule"] == "SPK001"


def test_process_protocol_round_trip():
    req = json.dumps({"source": "import pyspark\nx = df.toPandas()  # Bakı\n", "path": "j.py"}).encode()
    proc = subprocess.run([sys.executable, "-m", "sparkcheck.api"], input=req, capture_output=True,
                          env=env(PYTHONIOENCODING="cp1252"), check=True)
    assert json.loads(proc.stdout)["findings"][0]["rule"] == "SPK002"


def test_errors_are_reported_as_json():
    proc = subprocess.run([sys.executable, "-m", "sparkcheck.api"], input=b"not json", capture_output=True,
                          env=env())
    assert proc.returncode == 1 and "error" in json.loads(proc.stdout)


def test_broken_cell_does_not_hide_the_others():
    out = analyze_cells(["import pyspark\ndf = spark.table('t')", "df.filter(", "df.toPandas()"])
    by_rule = {f["rule"]: f for f in out["findings"]}
    assert by_rule["E999"]["cell"] == 2 and by_rule["SPK002"]["cell"] == 3
