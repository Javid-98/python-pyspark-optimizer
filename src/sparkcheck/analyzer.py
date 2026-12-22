"""Glue: load a file, run the selected analyzers, apply suppressions and line remapping."""

from __future__ import annotations

import ast
from dataclasses import dataclass, field

from .complexity import ComplexityConfig, analyze_complexity
from .edits import preview
from .measure_block import attach
from .models import FileReport, Finding, Severity
from .source import SourceUnit, is_suppressed, load, suppressions
from .spark_rules import analyze_spark, looks_like_spark


@dataclass
class Options:
    spark: bool = True
    complexity: bool = True
    all_files: bool = False  # run Spark rules even on files that don't look like Spark code
    select: set[str] = field(default_factory=set)  # rule-code prefixes to keep (empty = all)
    ignore: set[str] = field(default_factory=set)  # rule-code prefixes to drop
    complexity_config: ComplexityConfig = field(default_factory=ComplexityConfig)

    def wants(self, rule: str) -> bool:
        if self.select and not any(rule.startswith(s) for s in self.select):
            return False
        return not any(rule.startswith(i) for i in self.ignore)


def analyze_source(unit: SourceUnit, opts: Options) -> FileReport:
    report = FileReport(path=unit.path)
    try:
        tree = ast.parse(unit.text, filename=unit.path)
    except SyntaxError as e:
        path, line = unit.locate(e.lineno or 1)
        report.findings.append(Finding("E999", Severity.ERROR, path, line, (e.offset or 1) - 1,
                                       f"Syntax error: {e.msg}"))
        return report

    findings: list[Finding] = []
    if opts.spark and (opts.all_files or looks_like_spark(tree)):
        findings.extend(analyze_spark(tree, unit.path, unit.text))
    if opts.complexity:
        metrics, cfindings = analyze_complexity(tree, unit.path, opts.complexity_config)
        findings.extend(cfindings)
        report.functions = metrics

    sup = suppressions(unit.text)
    kept = [f for f in findings if opts.wants(f.rule) and not is_suppressed(f.rule, f.line, sup)]
    kept_ids = {id(f) for f in kept}
    for m in report.functions:
        m.findings = [f for f in m.findings if id(f) in kept_ids]

    for f in kept:
        if f.edits:
            f.diff = preview(unit.text, f.edits)

    attach(tree, unit.text, kept, unit.locate)

    # map combined notebook lines back to (cell, line)
    if unit.cell_map:
        for f in kept:
            f.path, f.line = unit.locate(f.line)
        for m in report.functions:
            m.path, m.line = unit.locate(m.line)
            _, m.end_line = unit.locate(m.end_line)

    for cell, line, col, msg in unit.invalid_cells:
        kept.append(Finding("E999", Severity.ERROR, f"{unit.path}#cell{cell}", line, col,
                            f"Syntax error: {msg} (this cell was skipped)"))
    report.findings = kept
    return report


def analyze_file(path: str, opts: Options) -> FileReport:
    try:
        unit = load(path)
    except (OSError, ValueError) as e:  # unreadable file / invalid notebook JSON
        return FileReport(path=path, findings=[Finding("E902", Severity.ERROR, path, 1, 0, f"Cannot read file: {e}")])
    return analyze_source(unit, opts)


def analyze_text(text: str, path: str = "<string>", opts: Options | None = None) -> FileReport:
    return analyze_source(SourceUnit(path=path, text=text), opts or Options())
