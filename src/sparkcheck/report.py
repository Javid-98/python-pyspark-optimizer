"""Rendering results as human-readable text or JSON."""

from __future__ import annotations

import json
import sys

from .console import supports_color
from .models import FileReport, FunctionMetrics, Severity


class Style:
    def __init__(self, enabled: bool):
        self.enabled = enabled

    def _c(self, code: str, s: str) -> str:
        return f"\033[{code}m{s}\033[0m" if self.enabled else s

    def bold(self, s): return self._c("1", s)
    def dim(self, s): return self._c("2", s)
    def red(self, s): return self._c("31", s)
    def yellow(self, s): return self._c("33", s)
    def blue(self, s): return self._c("34", s)
    def green(self, s): return self._c("32", s)

    def severity(self, sev: Severity) -> str:
        label = f"{sev.value:<7}"
        return {Severity.ERROR: self.red, Severity.WARNING: self.yellow, Severity.INFO: self.blue}[sev](label)

    def grade(self, g: str, width: int = 5) -> str:
        return (self.green if g in "AB" else self.yellow if g in "CD" else self.red)(f"{g:<{width}}")


def use_color(stream=None) -> bool:
    return supports_color(stream or sys.stdout)


def summarize(reports: list[FileReport]) -> dict:
    counts = {s.value: 0 for s in Severity}
    for r in reports:
        for f in r.findings:
            counts[f.severity.value] += 1
    return {"files": len(reports), **counts}


def render_json(reports: list[FileReport]) -> str:
    return json.dumps({"summary": summarize(reports), "files": [r.to_dict() for r in reports]}, indent=2,
                      ensure_ascii=True)  # pure ASCII: safe on any console or pipe


def render_text(reports: list[FileReport], *, show_fixes: bool = True, show_table: bool = False,
                top: int = 15, color: bool = False) -> str:
    st = Style(color)
    out: list[str] = []

    for r in reports:
        if not r.findings:
            continue
        out.append(st.bold(r.path))
        pad = " " * 21
        for f in sorted(r.findings, key=lambda f: (f.path, f.line, f.col)):
            loc = f"{f.path}:{f.line}:{f.col + 1}" if f.path != r.path else f"{f.line}:{f.col + 1}"
            out.append(f"  {loc:<10} {st.severity(f.severity)} {st.bold(f'{f.rule:<8}')} {f.message}")
            if not show_fixes:
                continue
            if f.suggestion:
                out.append(f"{pad}{st.dim('how: ' + f.suggestion)}")
            if f.diff:
                for ln in f.diff.splitlines():
                    out.append(pad + (st.red(ln) if ln.startswith("-") else st.green(ln) if ln.startswith("+") else ln))
            elif f.code:
                for ln in f.code.splitlines():
                    out.append(f"{pad}{st.dim('│')} {ln}")
        out.append("")

    if show_table:
        funcs: list[FunctionMetrics] = [m for r in reports for m in r.functions]
        funcs.sort(key=lambda m: (-m.cognitive, -m.cyclomatic, m.path, m.line))
        if funcs:
            shown = funcs[:top]
            out.append(st.bold(f"Most complex functions (top {len(shown)} of {len(funcs)})"))
            names = [f"{m.path}:{m.line} {m.qualname}" for m in shown]
            w = min(max(len(n) for n in names), 70)
            out.append(st.dim(f"  {'function':<{w}}  grade  cog   cc  nest  lines  est. Big-O"))
            for n, m in zip(names, shown):
                n = n if len(n) <= w else "…" + n[-(w - 1):]
                out.append(f"  {n:<{w}}  {st.grade(m.grade)}  {m.cognitive:>3}  {m.cyclomatic:>3}  "
                           f"{m.max_nesting:>4}  {m.length:>5}  {m.big_o}")
            out.append("")

    s = summarize(reports)
    parts = [f"{s['files']} file{'s' if s['files'] != 1 else ''} checked",
             st.red(f"{s['error']} error(s)") if s["error"] else f"{s['error']} error(s)",
             st.yellow(f"{s['warning']} warning(s)") if s["warning"] else f"{s['warning']} warning(s)",
             f"{s['info']} info"]
    out.append(" · ".join(parts))
    return "\n".join(out)
