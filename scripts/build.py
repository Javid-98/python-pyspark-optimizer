"""Build the browser extensions (Chrome + Firefox) and the VS Code extension into dist/.

    python scripts/build.py browser     # dist/browser/chrome, dist/browser/firefox (+ .zip for the stores)
    python scripts/build.py vscode      # dist/vscode/sparkcheck-<version>.vsix
    python scripts/build.py all

Both extensions bundle the sparkcheck Python package from src/, so they always run the same
analyzer as the CLI. Uses only the Python standard library.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import zipfile
from pathlib import Path
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parent.parent
PKG = ROOT / "src" / "sparkcheck"
DIST = ROOT / "dist"
PYODIDE = ROOT / "vendor" / "pyodide"
PYODIDE_FILES = ["pyodide.js", "pyodide.asm.js", "pyodide.asm.wasm", "python_stdlib.zip", "pyodide-lock.json"]
# Modules the browser extension does not need (terminal, git and process code, measuring in Spark)
SKIP_MODULES = {"impact.py", "cli.py", "hotspots.py", "console.py", "report.py", "__main__.py"}


def version() -> str:
    for line in (ROOT / "pyproject.toml").read_text().splitlines():
        if line.startswith("version"):
            return line.split("=")[1].strip().strip('"')
    raise SystemExit("version not found in pyproject.toml")


def copy_package(dest: Path, skip: set[str] = frozenset()) -> list[str]:
    dest.mkdir(parents=True, exist_ok=True)
    names = sorted(p.name for p in PKG.glob("*.py") if p.name not in skip)
    for name in names:
        shutil.copy2(PKG / name, dest / name)
    return names


def zip_dir(src: Path, out: Path, prefix: str = "") -> None:
    out.unlink(missing_ok=True)
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for f in sorted(src.rglob("*")):
            if f.is_file():
                z.write(f, prefix + f.relative_to(src).as_posix())


# ------------------------------------------------------------------------------ browser

def browser_manifest(target: str, ver: str) -> dict:
    m = json.loads((ROOT / "extensions" / "browser" / "manifest.base.json").read_text())
    m["version"] = ver
    if target == "chrome":
        m["minimum_chrome_version"] = "102"  # MV3 + scripting world MAIN + 'wasm-unsafe-eval'
    else:
        m["browser_specific_settings"] = {"gecko": {
            "id": "sparkcheck@sparkcheck.dev",
            "strict_min_version": "128.0",  # scripting.executeScript({world: "MAIN"})
            "data_collection_permissions": {"required": ["none"]},
        }}
    return m


def build_browser() -> list[Path]:
    missing = [f for f in PYODIDE_FILES if not (PYODIDE / f).exists()]
    if missing:
        raise SystemExit(f"Pyodide files missing ({', '.join(missing)}). Run: python scripts/fetch_pyodide.py")
    src = ROOT / "extensions" / "browser"
    ver = version()
    outputs = []
    for target in ("chrome", "firefox"):
        out = DIST / "browser" / target
        shutil.rmtree(out, ignore_errors=True)
        shutil.copytree(src, out, ignore=shutil.ignore_patterns("manifest.base.json", ".DS_Store"))
        (out / "manifest.json").write_text(json.dumps(browser_manifest(target, ver), indent=2, ensure_ascii=False))
        names = copy_package(out / "py" / "sparkcheck", SKIP_MODULES)
        (out / "py" / "files.json").write_text(json.dumps(names))
        (out / "pyodide").mkdir()
        for f in PYODIDE_FILES:
            shutil.copy2(PYODIDE / f, out / "pyodide" / f)
        archive = DIST / "browser" / f"sparkcheck-{target}-{ver}.zip"
        zip_dir(out, archive)
        outputs += [out, archive]
    return outputs


# ------------------------------------------------------------------------------ vscode

def build_vscode() -> list[Path]:
    src = ROOT / "extensions" / "vscode"
    pkg = json.loads((src / "package.json").read_text())
    pkg["version"] = version()
    stage = DIST / "vscode" / "extension"
    shutil.rmtree(stage, ignore_errors=True)
    shutil.copytree(src, stage, ignore=shutil.ignore_patterns("test", "node_modules", ".DS_Store", "*.vsix"))
    (stage / "package.json").write_text(json.dumps(pkg, indent=2))
    copy_package(stage / "python" / "sparkcheck", {"__main__.py"})
    shutil.copy2(ROOT / "LICENSE", stage / "LICENSE") if (ROOT / "LICENSE").exists() else None

    publisher, name, ver = pkg["publisher"], pkg["name"], pkg["version"]
    manifest = f"""<?xml version="1.0" encoding="utf-8"?>
<PackageManifest Version="2.0.0" xmlns="http://schemas.microsoft.com/developer/vsx-schema/2011">
  <Metadata>
    <Identity Language="en-US" Id="{escape(name)}" Version="{escape(ver)}" Publisher="{escape(publisher)}"/>
    <DisplayName>{escape(pkg["displayName"])}</DisplayName>
    <Description xml:space="preserve">{escape(pkg["description"])}</Description>
    <Tags>{escape(",".join(pkg.get("keywords", [])))}</Tags>
    <Categories>{escape(",".join(pkg.get("categories", [])))}</Categories>
    <GalleryFlags>Public</GalleryFlags>
    <Properties>
      <Property Id="Microsoft.VisualStudio.Code.Engine" Value="{escape(pkg["engines"]["vscode"])}"/>
      <Property Id="Microsoft.VisualStudio.Code.ExtensionKind" Value="workspace"/>
    </Properties>
    <Icon>extension/images/icon.png</Icon>
  </Metadata>
  <Installation><InstallationTarget Id="Microsoft.VisualStudio.Code"/></Installation>
  <Dependencies/>
  <Assets>
    <Asset Type="Microsoft.VisualStudio.Code.Manifest" Path="extension/package.json" Addressable="true"/>
    <Asset Type="Microsoft.VisualStudio.Services.Content.Details" Path="extension/README.md" Addressable="true"/>
    <Asset Type="Microsoft.VisualStudio.Services.Icons.Default" Path="extension/images/icon.png" Addressable="true"/>
  </Assets>
</PackageManifest>
"""
    content_types = """<?xml version="1.0" encoding="utf-8"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension=".json" ContentType="application/json"/>
  <Default Extension=".js" ContentType="application/javascript"/>
  <Default Extension=".py" ContentType="text/x-python"/>
  <Default Extension=".md" ContentType="text/markdown"/>
  <Default Extension=".png" ContentType="image/png"/>
  <Default Extension=".vsixmanifest" ContentType="text/xml"/>
  <Default Extension=".txt" ContentType="text/plain"/>
  <Default Extension="" ContentType="application/octet-stream"/>
</Types>
"""
    out = DIST / "vscode" / f"{name}-{ver}.vsix"
    out.unlink(missing_ok=True)
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("extension.vsixmanifest", manifest)
        z.writestr("[Content_Types].xml", content_types)
        for f in sorted(stage.rglob("*")):
            if f.is_file() and "__pycache__" not in f.parts:
                z.write(f, "extension/" + f.relative_to(stage).as_posix())
    return [out]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("target", choices=["browser", "vscode", "all"])
    args = ap.parse_args()
    built = []
    if args.target in ("vscode", "all"):
        built += build_vscode()
    if args.target in ("browser", "all"):
        built += build_browser()
    for p in built:
        print(f"built {p.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
