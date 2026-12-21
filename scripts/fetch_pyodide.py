"""Download the Pyodide runtime the browser extension bundles (Python compiled to WebAssembly).

    python scripts/fetch_pyodide.py               # into vendor/pyodide/
    python scripts/fetch_pyodide.py --verify      # check files against vendor/pyodide/SHA256SUMS

Only the core runtime and the Python standard library are fetched (no packages): sparkcheck needs
nothing else. The first download records SHA-256 sums in SHA256SUMS; commit that file so every later
download is verified against it, and reviewers can compare the bundled files with the official release.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
import urllib.request
from pathlib import Path

VERSION = "0.27.5"
BASE = "https://cdn.jsdelivr.net/pyodide/v{version}/full/"
FILES = ["pyodide.js", "pyodide.asm.js", "pyodide.asm.wasm", "python_stdlib.zip", "pyodide-lock.json"]
DEST = Path(__file__).resolve().parent.parent / "vendor" / "pyodide"


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_sums(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}
    return {name: digest for digest, name in (line.split() for line in path.read_text().splitlines() if line.strip())}


def verify(dest: Path) -> bool:
    sums = read_sums(dest / "SHA256SUMS")
    ok = bool(sums)
    for name in FILES:
        f = dest / name
        good = f.exists() and sums.get(name) == sha256(f)
        ok &= good
        print(f"{'ok ' if good else 'BAD'} {name}")
    return ok


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--version", default=VERSION)
    ap.add_argument("--verify", action="store_true")
    args = ap.parse_args()
    DEST.mkdir(parents=True, exist_ok=True)
    if args.verify:
        return 0 if verify(DEST) else 1

    version_file = DEST / "VERSION"
    if version_file.exists() and version_file.read_text().strip() != args.version:
        (DEST / "SHA256SUMS").unlink(missing_ok=True)  # different version: record fresh sums
    known = read_sums(DEST / "SHA256SUMS")
    for name in FILES:
        url = BASE.format(version=args.version) + name
        print(f"downloading {url}")
        with urllib.request.urlopen(url, timeout=120) as resp:  # noqa: S310 - fixed https URL
            data = resp.read()
        digest = hashlib.sha256(data).hexdigest()
        if name in known and known[name] != digest:
            print(f"checksum mismatch for {name}: expected {known[name]}, got {digest}", file=sys.stderr)
            return 1
        (DEST / name).write_bytes(data)
        known[name] = digest
        print(f"  {len(data) / 1e6:.1f} MB  sha256 {digest}")
    (DEST / "SHA256SUMS").write_text("".join(f"{known[n]}  {n}\n" for n in FILES))
    version_file.write_text(args.version + "\n")
    print(f"Pyodide {args.version} ready in {DEST}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
