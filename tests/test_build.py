"""The packaging script produces loadable extension packages (no network needed)."""

import importlib.util
import json
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture()
def build(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("build", ROOT / "scripts" / "build.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "DIST", tmp_path / "dist")
    fake = tmp_path / "pyodide"
    fake.mkdir()
    for name in mod.PYODIDE_FILES:
        (fake / name).write_text("stub")
    monkeypatch.setattr(mod, "PYODIDE", fake)
    return mod


def test_browser_packages(build):
    build.build_browser()
    for target in ("chrome", "firefox"):
        out = build.DIST / "browser" / target
        m = json.loads((out / "manifest.json").read_text())
        assert m["permissions"] == ["activeTab", "scripting"]
        assert "host_permissions" not in m
        assert "connect-src 'self'" in m["content_security_policy"]["extension_pages"]
        for path in ("popup.html", "popup.js", "analyzer.js", "page/notebook.js", "icons/icon-128.png",
                     "pyodide/pyodide.js", "py/sparkcheck/api.py"):
            assert (out / path).exists(), path
        names = json.loads((out / "py" / "files.json").read_text())
        assert "api.py" in names and "cli.py" not in names
        assert not (out / "manifest.base.json").exists()
    assert json.loads((build.DIST / "browser" / "firefox" / "manifest.json").read_text()
                      )["browser_specific_settings"]["gecko"]["strict_min_version"] == "128.0"


def test_vsix(build):
    [vsix] = build.build_vscode()
    names = zipfile.ZipFile(vsix).namelist()
    assert {"extension.vsixmanifest", "[Content_Types].xml", "extension/package.json",
            "extension/extension.js", "extension/python/sparkcheck/api.py"} <= set(names)
    assert not any("/test/" in n for n in names)


def test_popup_scripts_do_not_redeclare_globals():
    """popup.html loads classic scripts into one global scope: a top-level const/let/class/function
    declared in two of them is a SyntaxError that stops the later script (the popup never starts)."""
    import re

    browser = Path(__file__).parent.parent / "extensions" / "browser"
    page = (browser / "popup.html").read_text()
    scripts = [s for s in re.findall(r'<script src="([^"]+)"', page) if not s.startswith("pyodide/")]
    assert scripts, "no scripts found in popup.html"
    seen = {}
    for name in scripts:
        src = (browser / name).read_text()
        for decl in re.findall(r"^(?:const|let|class|(?:async\s+)?function)\s+([A-Za-z_$][\w$]*)", src, re.M):
            assert decl not in seen, f"{decl!r} is declared at top level in both {seen[decl]} and {name}"
            seen[decl] = name
