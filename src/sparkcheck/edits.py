"""Rendering suggested edits (ast coordinates) as -/+ previews. Nothing here writes files."""

from __future__ import annotations

import difflib

from .models import Edit


class OverlappingEdits(ValueError):
    pass


def _resolver(text: str):
    lines = text.splitlines(keepends=True)
    starts, pos = [], 0
    for ln in lines:
        starts.append(pos)
        pos += len(ln)

    def offset(line: int, col: int) -> int:
        if line - 1 >= len(lines):
            return len(text)
        raw = lines[line - 1].encode("utf-8")
        return starts[line - 1] + len(raw[:col].decode("utf-8", errors="ignore"))  # ast cols are byte offsets

    return offset


def _spans(text: str, edits: list[Edit]) -> list[tuple[int, int, str]]:
    offset = _resolver(text)
    return [(offset(e.line, e.col), offset(e.end_line, e.end_col), e.text) for e in edits]


def _overlaps(a: tuple[int, int], b: tuple[int, int]) -> bool:
    (s1, e1), (s2, e2) = a, b
    ins1, ins2 = s1 == e1, s2 == e2
    if ins1 and ins2:
        return s1 == s2  # two insertions at one point: their order would be ambiguous
    if ins1:
        return s2 < s1 < e2
    if ins2:
        return s1 < s2 < e1
    return s1 < e2 and s2 < e1


def apply_edits(text: str, edits: list[Edit]) -> str:
    spans = sorted(_spans(text, edits), key=lambda s: (s[0], s[1]))
    for a, b in zip(spans, spans[1:]):
        if _overlaps(a[:2], b[:2]):
            raise OverlappingEdits(f"edits overlap at offset {b[0]}")
    nl = "\r\n" if "\r\n" in text else "\n"
    out = text
    for start, end, new in reversed(spans):
        if start == len(out) and out and not out.endswith(("\n", "\r")):
            new = nl + new
        out = out[:start] + new + out[end:]
    return out



def preview(text: str, edits: list[Edit]) -> str:
    """Compact -/+ lines showing what the edits change."""
    try:
        after = apply_edits(text, edits)
    except OverlappingEdits:
        return ""
    out = []
    for ln in difflib.unified_diff(text.splitlines(), after.splitlines(), lineterm="", n=0):
        if ln.startswith(("---", "+++", "@@")):
            continue
        out.append(ln)
    return "\n".join(out)
