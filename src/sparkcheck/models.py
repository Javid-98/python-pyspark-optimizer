from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import Enum


class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"

    @property
    def rank(self) -> int:
        return {"info": 0, "warning": 1, "error": 2}[self.value]


@dataclass
class Edit:
    """A suggested change: replace source from (line, col) to (end_line, end_col) with text.

    Used only to render the before/after preview of a suggestion; sparkcheck never writes files.

    Lines are 1-based; columns are 0-based UTF-8 byte offsets, as in Python's ast.
    An insertion has start == end.
    """

    line: int
    col: int
    end_line: int
    end_col: int
    text: str


@dataclass
class Finding:
    rule: str
    severity: Severity
    path: str
    line: int
    col: int
    message: str
    suggestion: str = ""
    code: str = ""  # suggested code, built from the analyzed source
    edits: list[Edit] = field(default_factory=list)  # internal: what `diff` is rendered from
    diff: str = ""  # suggested change as -/+ lines
    trial: dict = field(default_factory=dict)  # hints for measuring: edits, lines, changes, conf... (measure_block.py)
    measure: dict | None = None  # what the "measure on my data" cell is rendered from, or why there is none

    def to_dict(self) -> dict:
        d = asdict(self)
        d["severity"] = self.severity.value
        d.pop("edits")
        d.pop("trial")
        d.pop("measure")
        return d


@dataclass
class FunctionMetrics:
    name: str
    qualname: str
    path: str
    line: int
    end_line: int
    cyclomatic: int
    cognitive: int
    max_nesting: int
    length: int
    params: int
    returns: int
    big_o: str
    grade: str = "A"
    findings: list[Finding] = field(default_factory=list)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["findings"] = [f.to_dict() for f in self.findings]
        return d


@dataclass
class FileReport:
    path: str
    findings: list[Finding] = field(default_factory=list)
    functions: list[FunctionMetrics] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "path": self.path,
            "findings": [f.to_dict() for f in self.findings],
            "functions": [m.to_dict() for m in self.functions],
        }
