"""Hotspots: files that are both complex and frequently changed (complexity x git churn)."""

from __future__ import annotations

import os
import subprocess
from collections import Counter
from dataclasses import dataclass

from .analyzer import Options, analyze_file


class NotAGitRepo(RuntimeError):
    pass


@dataclass
class Hotspot:
    path: str
    commits: int
    total_cognitive: int
    worst_function: str
    worst_cognitive: int
    score: int

    def to_dict(self) -> dict:
        return self.__dict__.copy()


def _git(repo: str, *args: str) -> str:
    try:
        out = subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True, check=True)
    except FileNotFoundError as e:
        raise NotAGitRepo("git is not installed") from e
    except subprocess.CalledProcessError as e:
        raise NotAGitRepo(e.stderr.strip() or f"{repo} is not a git repository") from e
    return out.stdout


def git_churn(repo: str, since: str | None = None) -> tuple[str, Counter]:
    root = _git(repo, "rev-parse", "--show-toplevel").strip()
    args = ["log", "--format=", "--name-only", "--no-renames"]
    if since:
        args.append(f"--since={since}")
    counts: Counter = Counter()
    for line in _git(root, *args).splitlines():
        line = line.strip()
        if line.endswith((".py", ".ipynb")):
            counts[line] += 1
    return root, counts


def find_hotspots(repo: str, since: str | None = None, top: int = 10) -> list[Hotspot]:
    root, churn = git_churn(repo, since)
    opts = Options(spark=False, complexity=True)
    spots: list[Hotspot] = []
    for rel, commits in churn.items():
        full = os.path.join(root, rel)
        if not os.path.isfile(full):
            continue  # deleted since
        report = analyze_file(full, opts)
        if not report.functions:
            continue
        total = sum(m.cognitive for m in report.functions)
        worst = max(report.functions, key=lambda m: m.cognitive)
        spots.append(Hotspot(rel, commits, total, worst.qualname, worst.cognitive, commits * total))
    spots.sort(key=lambda h: (-h.score, h.path))
    return spots[:top]
