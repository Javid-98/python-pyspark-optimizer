"""Command-line interface.

    sparkcheck check [PATH...]        # Spark rules + complexity (default)
    sparkcheck spark [PATH...]        # only PySpark anti-patterns
    sparkcheck complexity [PATH...]   # only complexity / Big-O
    sparkcheck hotspots [REPO]        # complexity x git churn
    sparkcheck rules                  # list every rule
"""

from __future__ import annotations

import argparse
import json
import os
import sys

from . import __version__
from .analyzer import Options, analyze_file
from .complexity import ALL_RULES as COMPLEXITY_RULES, ComplexityConfig
from .console import setup_streams
from .hotspots import NotAGitRepo, find_hotspots
from .report import render_json, render_text, use_color
from .source import iter_python_files
from .spark_rules import RULES as SPARK_RULES

FAIL_LEVELS = {"info": 0, "warning": 1, "error": 2, "never": 99}


def _codes(value: str) -> set[str]:
    return {c.strip().upper() for c in value.split(",") if c.strip()}


def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("paths", nargs="*", default=["."], help="files or directories (default: .)")
    p.add_argument("--format", choices=["text", "json"], default="text")
    p.add_argument("--fail-on", choices=list(FAIL_LEVELS), default="warning",
                   help="exit 1 if any finding is at least this severe (default: warning)")
    p.add_argument("--select", type=_codes, default=set(), help="only these rule codes/prefixes, e.g. SPK,PERF001")
    p.add_argument("--ignore", type=_codes, default=set(), help="skip these rule codes/prefixes")
    p.add_argument("--exclude", action="append", default=[], help="glob of paths to skip (repeatable)")
    p.add_argument("--no-fixes", action="store_true", help="hide advice and suggested code")
    p.add_argument("--color", choices=["auto", "always", "never"], default="auto")


def _add_spark(p: argparse.ArgumentParser) -> None:
    p.add_argument("--all-files", action="store_true",
                   help="apply Spark rules to every file, not just ones that import pyspark / use `spark`")


def _add_complexity(p: argparse.ArgumentParser) -> None:
    d = ComplexityConfig()
    p.add_argument("--max-cognitive", type=int, default=d.max_cognitive)
    p.add_argument("--max-cyclomatic", type=int, default=d.max_cyclomatic)
    p.add_argument("--max-nesting", type=int, default=d.max_nesting)
    p.add_argument("--max-params", type=int, default=d.max_params)
    p.add_argument("--max-length", type=int, default=d.max_length)
    p.add_argument("--top", type=int, default=15, help="rows in the most-complex-functions table")
    p.add_argument("--no-table", action="store_true", help="hide the most-complex-functions table")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="sparkcheck",
                                     description="Find PySpark anti-patterns and complex / slow Python code.")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command")

    check = sub.add_parser("check", help="Spark rules + complexity (default)")
    _add_common(check); _add_spark(check); _add_complexity(check)  # noqa: E702

    spark = sub.add_parser("spark", help="PySpark anti-patterns only")
    _add_common(spark); _add_spark(spark)  # noqa: E702

    cx = sub.add_parser("complexity", help="complexity metrics and Big-O hints only")
    _add_common(cx); _add_complexity(cx)  # noqa: E702

    hs = sub.add_parser("hotspots", help="rank files by complexity x git churn")
    hs.add_argument("repo", nargs="?", default=".")
    hs.add_argument("--since", help='limit history, e.g. "6 months ago"')
    hs.add_argument("--top", type=int, default=10)
    hs.add_argument("--format", choices=["text", "json"], default="text")

    rules = sub.add_parser("rules", help="list all rules")
    rules.add_argument("--format", choices=["text", "json"], default="text")
    return parser


def _cmd_rules(args) -> int:
    all_rules = {**SPARK_RULES, **COMPLEXITY_RULES}
    if args.format == "json":
        print(json.dumps([{"code": r.code, "severity": r.severity.value, "title": r.title, "why": r.why,
                           "fix": r.fix} for r in all_rules.values()], indent=2))
        return 0
    for r in all_rules.values():
        print(f"{r.code}  [{r.severity.value}]  {r.title}\n    why: {r.why}\n    fix: {r.fix}\n")
    return 0


def _cmd_hotspots(args) -> int:
    try:
        spots = find_hotspots(args.repo, args.since, args.top)
    except NotAGitRepo as e:
        print(f"sparkcheck: {e}", file=sys.stderr)
        return 2
    if args.format == "json":
        print(json.dumps([s.to_dict() for s in spots], indent=2))
        return 0
    if not spots:
        print("No Python files with history found.")
        return 0
    w = min(max(len(s.path) for s in spots), 60)
    print(f"{'file':<{w}}  score  commits  cognitive  worst function")
    for s in spots:
        print(f"{s.path:<{w}}  {s.score:>5}  {s.commits:>7}  {s.total_cognitive:>9}  "
              f"{s.worst_function} ({s.worst_cognitive})")
    return 0


def _cmd_analyze(args) -> int:
    cmd = args.command
    opts = Options(
        spark=cmd in {"check", "spark"},
        complexity=cmd in {"check", "complexity"},
        all_files=getattr(args, "all_files", False),
        select=args.select,
        ignore=args.ignore,
    )
    if opts.complexity:
        opts.complexity_config = ComplexityConfig(args.max_cognitive, args.max_cyclomatic, args.max_nesting,
                                                  args.max_params, args.max_length)
    missing = [p for p in args.paths if not os.path.exists(p)]
    if missing:
        print(f"sparkcheck: path not found: {', '.join(missing)}", file=sys.stderr)
        return 2
    files = list(iter_python_files(args.paths, args.exclude))


    reports = [analyze_file(f, opts) for f in files]

    if args.format == "json":
        print(render_json(reports))
    else:
        color = args.color == "always" or (args.color == "auto" and use_color())
        print(render_text(reports, show_fixes=not args.no_fixes,
                          show_table=opts.complexity and not getattr(args, "no_table", False),
                          top=getattr(args, "top", 15), color=color))

    threshold = FAIL_LEVELS[args.fail_on]
    worst = max((f.severity.rank for r in reports for f in r.findings), default=-1)
    return 1 if worst >= threshold else 0


def main(argv: list[str] | None = None) -> int:
    setup_streams()
    argv = list(sys.argv[1:] if argv is None else argv)
    known = {"check", "spark", "complexity", "hotspots", "rules"}
    if not argv or (argv[0] not in known and argv[0] not in {"-h", "--help", "--version"}):
        argv.insert(0, "check")
    args = build_parser().parse_args(argv)
    if args.command == "rules":
        return _cmd_rules(args)
    if args.command == "hotspots":
        return _cmd_hotspots(args)
    return _cmd_analyze(args)


if __name__ == "__main__":
    sys.exit(main())
