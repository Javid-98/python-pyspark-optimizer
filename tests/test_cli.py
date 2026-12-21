import json
import subprocess
from pathlib import Path

import pytest

from sparkcheck.cli import main

ROOT = Path(__file__).parent.parent
EXAMPLES = ROOT / "examples"


def test_check_examples_text(capsys):
    code = main(["check", str(EXAMPLES), "--color", "never"])
    out = capsys.readouterr().out
    assert code == 1
    assert "SPK001" in out and "PERF001" in out
    assert "Most complex functions" in out
    assert "how:" in out


def test_default_subcommand_is_check(capsys):
    assert main([str(EXAMPLES / "slow_python.py"), "--color", "never"]) == 1
    assert "PERF" in capsys.readouterr().out


def test_json_output(capsys):
    main(["spark", str(EXAMPLES / "bad_spark_job.py"), "--format", "json"])
    data = json.loads(capsys.readouterr().out)
    assert data["summary"]["files"] == 1
    rules = {f["rule"] for f in data["files"][0]["findings"]}
    assert "SPK009" in rules
    assert not data["files"][0]["functions"]  # complexity not run in `spark` mode


def test_fail_on_never(capsys):
    assert main(["check", str(EXAMPLES), "--fail-on", "never"]) == 0


def test_clean_file_exits_zero(tmp_path, capsys):
    f = tmp_path / "ok.py"
    f.write_text("def add(a, b):\n    return a + b\n")
    assert main(["check", str(f)]) == 0


def test_missing_path(capsys):
    assert main(["check", "/no/such/path"]) == 2


def test_rules_listing(capsys):
    assert main(["rules", "--format", "json"]) == 0
    codes = {r["code"] for r in json.loads(capsys.readouterr().out)}
    assert {"SPK001", "PERF001", "CPX001"} <= codes


def test_notebook_cells_are_mapped(tmp_path, capsys):
    nb = {
        "cells": [
            {"cell_type": "markdown", "source": ["# title"]},
            {"cell_type": "code", "source": ["%pip install x\n", "df = spark.table('t')\n"]},
            {"cell_type": "code", "source": ["pdf = df.toPandas()\n"]},
        ],
        "metadata": {}, "nbformat": 4, "nbformat_minor": 5,
    }
    p = tmp_path / "nb.ipynb"
    p.write_text(json.dumps(nb))
    main(["spark", str(p), "--format", "json"])
    findings = json.loads(capsys.readouterr().out)["files"][0]["findings"]
    hit = next(f for f in findings if f["rule"] == "SPK002")
    assert hit["path"].endswith("nb.ipynb#cell2") and hit["line"] == 1


def _git(cwd, *args):
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True)


def test_hotspots(tmp_path, capsys):
    try:
        _git(tmp_path, "init", "-q")
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("git unavailable")
    _git(tmp_path, "config", "user.email", "t@example.com")
    _git(tmp_path, "config", "user.name", "t")
    hot = tmp_path / "hot.py"
    cold = tmp_path / "cold.py"
    cold.write_text("def f():\n    return 1\n")
    for i in range(3):
        hot.write_text(f"def g(a, b):\n    if a:\n        if b:\n            return {i}\n")
        _git(tmp_path, "add", ".")
        _git(tmp_path, "commit", "-q", "-m", f"c{i}")
    assert main(["hotspots", str(tmp_path), "--format", "json"]) == 0
    spots = json.loads(capsys.readouterr().out)
    assert spots[0]["path"] == "hot.py" and spots[0]["commits"] == 3


def test_hotspots_outside_git(tmp_path, capsys):
    assert main(["hotspots", str(tmp_path)]) == 2
