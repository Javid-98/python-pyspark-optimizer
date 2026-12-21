"""Python complexity metrics and Big-O hints.

Per function:
  * cyclomatic complexity  - number of independent paths (McCabe)
  * cognitive complexity   - how hard the code is to *read*; nesting costs more (SonarSource-style)
  * max nesting, length, parameter and return counts
  * an estimated Big-O, from loop nesting plus hidden linear-time operations inside loops

Big-O is a heuristic estimate in terms of "n = size of the inputs being looped over".
"""

from __future__ import annotations

import ast
from dataclasses import dataclass

from .models import Finding, FunctionMetrics, Severity
from .spark_rules import Rule

PERF_RULES: dict[str, Rule] = {r.code: r for r in [
    Rule("PERF001", Severity.WARNING, "Membership test on a list inside a loop",
         "`x in some_list` is O(n); inside a loop the whole thing becomes O(n²).",
         "Convert the list to a set (or dict) once before the loop: O(1) lookups."),
    Rule("PERF002", Severity.WARNING, "list.pop(0) / list.insert(0, x) inside a loop",
         "Shifting every element is O(n) per call.",
         "Use collections.deque with popleft() / appendleft()."),
    Rule("PERF003", Severity.WARNING, "Repeated concatenation inside a loop",
         "Strings (and `lst = lst + [...]`) are copied on every iteration: O(n²) total.",
         'Collect parts in a list and "".join(parts) once, or use lst.append()/lst.extend().'),
    Rule("PERF004", Severity.INFO, "Nested loops over the same collection",
         "Comparing every element with every other element is O(n²).",
         "Index the data with a dict/set, sort + two pointers, or itertools.combinations if pairs are needed."),
    Rule("PERF005", Severity.WARNING, "Exponential tree recursion without memoization",
         "Each call branches into several recursive calls that recompute the same sub-problems.",
         "Add @functools.lru_cache / @functools.cache, or rewrite iteratively (dynamic programming)."),
    Rule("PERF006", Severity.WARNING, "Row-by-row pandas iteration",
         "iterrows()/itertuples()/apply(axis=1) run Python per row and skip vectorized C code.",
         "Use vectorized column operations, np.where, merge/map, or groupby."),
    Rule("PERF007", Severity.INFO, "Sorting inside a loop",
         "Each sort is O(n log n); repeated inside a loop the cost multiplies.",
         "Sort once outside the loop, or keep a heap (heapq) / bisect.insort for incremental order."),
    Rule("PERF008", Severity.WARNING, "Linear list search inside a loop",
         "list.index()/count()/remove() scan the list each call: O(n²) in a loop.",
         "Pre-compute a dict of value -> position/count, or use a set."),
]}

CPX_RULES: dict[str, Rule] = {r.code: r for r in [
    Rule("CPX001", Severity.WARNING, "High cognitive complexity",
         "Deeply nested and branching code is hard to read and to test.",
         "Extract nested blocks into well-named helpers; use guard clauses / early returns."),
    Rule("CPX002", Severity.WARNING, "High cyclomatic complexity",
         "Many independent paths means many test cases are needed for full coverage.",
         "Split the function by responsibility; replace if/elif ladders with a dict dispatch."),
    Rule("CPX003", Severity.INFO, "Deep nesting",
         "Each nesting level adds mental context the reader must keep.",
         "Invert conditions and return early; move inner loops into functions."),
    Rule("CPX004", Severity.INFO, "Too many parameters",
         "Long parameter lists are error-prone at call sites.",
         "Group related parameters into a dataclass / config object."),
    Rule("CPX005", Severity.INFO, "Long function",
         "Long functions usually do more than one thing.",
         "Split into smaller functions with single responsibilities."),
]}

ALL_RULES: dict[str, Rule] = {**PERF_RULES, **CPX_RULES}

DEF_NODES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
LOOP_NODES = (ast.For, ast.AsyncFor, ast.While)
COMP_NODES = (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)
MEMO_DECORATORS = {"lru_cache", "cache", "cached", "memoize", "memoized", "cached_property"}
_MATCH = getattr(ast, "Match", None)
_TRY_NODES = tuple(t for t in (ast.Try, getattr(ast, "TryStar", None)) if t is not None)


@dataclass
class ComplexityConfig:
    max_cognitive: int = 15
    max_cyclomatic: int = 10
    max_nesting: int = 4
    max_params: int = 6
    max_length: int = 80


def grade(cognitive: int) -> str:
    for limit, letter in ((5, "A"), (10, "B"), (20, "C"), (30, "D"), (40, "E")):
        if cognitive <= limit:
            return letter
    return "F"


def format_big_o(exponent: int, log: bool, exponential: bool = False) -> str:
    if exponential:
        return "O(2^n)"
    if exponent <= 0 and not log:
        return "O(1)"
    base = {0: "", 1: "n", 2: "n²", 3: "n³"}.get(exponent, f"n^{exponent}")
    if log:
        base = f"{base} log n".strip()
    return f"O({base})"


def _scope_walk(nodes):
    """Walk statements/expressions without entering nested function or class definitions."""
    stack = [n for n in nodes if not isinstance(n, DEF_NODES)]
    while stack:
        n = stack.pop()
        yield n
        for c in ast.iter_child_nodes(n):
            if not isinstance(c, DEF_NODES):
                stack.append(c)


def _decorator_names(node) -> set[str]:
    names = set()
    for d in getattr(node, "decorator_list", []):
        target = d.func if isinstance(d, ast.Call) else d
        if isinstance(target, ast.Attribute):
            names.add(target.attr)
        elif isinstance(target, ast.Name):
            names.add(target.id)
    return names


# --------------------------------------------------------------------------------------
# Cyclomatic / cognitive
# --------------------------------------------------------------------------------------

def cyclomatic(body: list[ast.stmt]) -> int:
    cc = 1
    for n in _scope_walk(body):
        if isinstance(n, (ast.If, ast.IfExp, ast.ExceptHandler) + LOOP_NODES):
            cc += 1
        elif isinstance(n, ast.BoolOp):
            cc += len(n.values) - 1
        elif isinstance(n, ast.comprehension):
            cc += 1 + len(n.ifs)
        elif _MATCH is not None and isinstance(n, ast.match_case):
            cc += 1
    return cc


class _Cognitive:
    def __init__(self, func_name: str | None):
        self.func_name = func_name
        self.score = 0
        self.max_nesting = 0

    def block(self, nodes: list[ast.stmt], nesting: int) -> None:
        if nodes:
            self.max_nesting = max(self.max_nesting, nesting)
        for n in nodes:
            self.stmt(n, nesting)

    def stmt(self, node: ast.AST, nesting: int, is_elif: bool = False) -> None:
        if isinstance(node, DEF_NODES):
            return  # nested definitions are measured on their own
        if isinstance(node, ast.If):
            self.score += 1 if is_elif else 1 + nesting
            self.expr(node.test, nesting)
            self.block(node.body, nesting + 1)
            orelse = node.orelse
            if len(orelse) == 1 and isinstance(orelse[0], ast.If) and orelse[0].col_offset == node.col_offset:
                self.stmt(orelse[0], nesting, is_elif=True)
            elif orelse:
                self.score += 1
                self.block(orelse, nesting + 1)
            return
        if isinstance(node, LOOP_NODES):
            self.score += 1 + nesting
            self.expr(node.test if isinstance(node, ast.While) else node.iter, nesting)
            self.block(node.body, nesting + 1)
            if node.orelse:
                self.score += 1
                self.block(node.orelse, nesting + 1)
            return
        if _TRY_NODES and isinstance(node, _TRY_NODES):
            self.block(node.body, nesting)
            for h in node.handlers:
                self.score += 1 + nesting
                self.block(h.body, nesting + 1)
            self.block(node.orelse, nesting)
            self.block(node.finalbody, nesting)
            return
        if _MATCH is not None and isinstance(node, _MATCH):
            self.score += 1 + nesting
            self.expr(node.subject, nesting)
            for case in node.cases:
                self.block(case.body, nesting + 1)
            return
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.stmt):
                self.stmt(child, nesting)
            else:
                self.expr(child, nesting)

    def expr(self, node: ast.AST | None, nesting: int) -> None:
        if node is None:
            return
        if isinstance(node, ast.BoolOp):
            self.score += 1
        elif isinstance(node, ast.IfExp):
            self.score += 1 + nesting
            for c in ast.iter_child_nodes(node):
                self.expr(c, nesting + 1)
            return
        elif isinstance(node, ast.Lambda):
            self.expr(node.body, nesting + 1)
            return
        elif isinstance(node, ast.comprehension):
            self.score += 1 + len(node.ifs)
        elif isinstance(node, ast.Call) and self.func_name and _is_self_call(node, self.func_name):
            self.score += 1  # recursion
        for c in ast.iter_child_nodes(node):
            self.expr(c, nesting)


def _is_self_call(node: ast.Call, func_name: str) -> bool:
    f = node.func
    if isinstance(f, ast.Name):
        return f.id == func_name
    return isinstance(f, ast.Attribute) and f.attr == func_name and isinstance(f.value, ast.Name) \
        and f.value.id in {"self", "cls"}


# --------------------------------------------------------------------------------------
# Performance / Big-O
# --------------------------------------------------------------------------------------

def _value_kind(v: ast.AST) -> str:
    if isinstance(v, (ast.List, ast.ListComp)):
        return "list"
    if isinstance(v, (ast.Constant,)) and isinstance(v.value, str) or isinstance(v, ast.JoinedStr):
        return "str"
    if isinstance(v, ast.Call) and isinstance(v.func, ast.Name) and v.func.id in {"list", "str", "sorted"}:
        return "str" if v.func.id == "str" else "list"
    return "other"


def _annotation_kind(a: ast.AST | None) -> str:
    if a is None:
        return "other"
    target = a.value if isinstance(a, ast.Subscript) else a
    name = target.id if isinstance(target, ast.Name) else getattr(target, "attr", None)
    return {"list": "list", "List": "list", "str": "str"}.get(name or "", "other")


def _collect_kinds(nodes, args: ast.arguments | None) -> tuple[set[str], set[str]]:
    kinds: dict[str, set[str]] = {}
    if args is not None:
        for a in args.posonlyargs + args.args + args.kwonlyargs:
            kinds.setdefault(a.arg, set()).add(_annotation_kind(a.annotation))
    for n in _scope_walk(nodes):
        if isinstance(n, ast.Assign):
            for t in n.targets:
                if isinstance(t, ast.Name):
                    kinds.setdefault(t.id, set()).add(_value_kind(n.value))
        elif isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name):
            k = _annotation_kind(n.annotation)
            kinds.setdefault(n.target.id, set()).add(k if k != "other" or n.value is None else _value_kind(n.value))
        elif isinstance(n, (ast.For, ast.AsyncFor, ast.comprehension)) and isinstance(n.target, ast.Name):
            kinds.setdefault(n.target.id, set()).add("other")
    lists = {k for k, v in kinds.items() if v == {"list"}}
    strs = {k for k, v in kinds.items() if v == {"str"}}
    # `s += x` where s is the str: allow names that are str + augmented only
    return lists, strs


class _Perf(ast.NodeVisitor):
    def __init__(self, path: str, lists: set[str], strs: set[str]):
        self.path = path
        self.lists = lists
        self.strs = strs
        self.findings: list[Finding] = []
        self.loop_depth = 0  # any loop
        self.n_depth = 0  # loops that scale with input
        self.iters: list[str] = []
        self.mutated: list[set[str]] = []  # names grown/reassigned inside each enclosing loop
        self.exponent = 0
        self.log = False

    def add(self, code: str, node: ast.AST, detail: str = "") -> None:
        r = PERF_RULES[code]
        self.findings.append(Finding(code, r.severity, self.path, node.lineno, node.col_offset,
                                     r.title + (f": {detail}" if detail else ""), r.fix))

    def cost(self, exponent: int, log: bool = False) -> None:
        if (exponent, log) > (self.exponent, self.log):
            self.exponent, self.log = exponent, log

    # nested definitions are analyzed separately
    def visit_FunctionDef(self, node):  # noqa: N802
        return

    visit_AsyncFunctionDef = visit_ClassDef = visit_FunctionDef

    @staticmethod
    def _constant_range(it: ast.AST) -> bool:
        return (isinstance(it, ast.Call) and isinstance(it.func, ast.Name) and it.func.id == "range"
                and all(isinstance(a, ast.Constant) for a in it.args))

    @staticmethod
    def _mutated_names(body) -> set[str]:
        names: set[str] = set()
        for n in _scope_walk(body):
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and isinstance(n.func.value, ast.Name) \
                    and n.func.attr in {"append", "extend", "insert", "add", "update", "appendleft"}:
                names.add(n.func.value.id)
            elif isinstance(n, ast.AugAssign) and isinstance(n.target, ast.Name):
                names.add(n.target.id)
        return names

    def _enter_loop(self, node: ast.AST, it: ast.AST | None) -> tuple[bool, str | None]:
        scales = it is None or not self._constant_range(it)
        key = None
        if it is not None and isinstance(it, (ast.Name, ast.Attribute)):
            key = ast.dump(it)
            if key in self.iters:
                self.add("PERF004", node, f"iterating `{ast.unparse(it)}` inside a loop over itself")
        self.loop_depth += 1
        if scales:
            self.n_depth += 1
            self.cost(self.n_depth)
        if key:
            self.iters.append(key)
        return scales, key

    def _exit_loop(self, scales: bool, key: str | None) -> None:
        self.loop_depth -= 1
        if scales:
            self.n_depth -= 1
        if key:
            self.iters.pop()

    def visit_For(self, node):  # noqa: N802
        self.visit(node.iter)
        scales, key = self._enter_loop(node, node.iter)
        self.mutated.append(self._mutated_names(node.body))
        for s in node.body + node.orelse:
            self.visit(s)
        self.mutated.pop()
        self._exit_loop(scales, key)

    visit_AsyncFor = visit_For

    def visit_While(self, node):  # noqa: N802
        scales, key = self._enter_loop(node, None)
        self.mutated.append(self._mutated_names(node.body))
        self.generic_visit(node)
        self.mutated.pop()
        self._exit_loop(scales, key)

    def _comp(self, node):
        entered = []
        for gen in node.generators:
            self.visit(gen.iter)
            entered.append(self._enter_loop(gen.iter, gen.iter))
            for cond in gen.ifs:
                self.visit(cond)
        for field in ("elt", "key", "value"):
            if hasattr(node, field):
                self.visit(getattr(node, field))
        for scales, key in reversed(entered):
            self._exit_loop(scales, key)

    visit_ListComp = visit_SetComp = visit_DictComp = visit_GeneratorExp = _comp

    def visit_Compare(self, node):  # noqa: N802
        if self.loop_depth:
            for op, right in zip(node.ops, node.comparators):
                if isinstance(op, (ast.In, ast.NotIn)) and isinstance(right, ast.Name) and right.id in self.lists:
                    self.add("PERF001", node, f"`... in {right.id}`")
                    self.cost(self.n_depth + 1)
        self.generic_visit(node)

    def visit_AugAssign(self, node):  # noqa: N802
        if self.loop_depth and isinstance(node.op, ast.Add) and isinstance(node.target, ast.Name) \
                and node.target.id in self.strs:
            self.add("PERF003", node, f"`{node.target.id} += ...` on a string")
            self.cost(self.n_depth + 1)
        self.generic_visit(node)

    def visit_Assign(self, node):  # noqa: N802
        v = node.value
        if self.loop_depth and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name) \
                and isinstance(v, ast.BinOp) and isinstance(v.op, ast.Add) and isinstance(v.left, ast.Name):
            name = node.targets[0].id
            if v.left.id == name and name in (self.strs | self.lists):
                self.add("PERF003", node, f"`{name} = {name} + ...`")
                self.cost(self.n_depth + 1)
        self.generic_visit(node)

    def visit_Call(self, node):  # noqa: N802
        f = node.func
        method = f.attr if isinstance(f, ast.Attribute) else None
        recv = f.value.id if isinstance(f, ast.Attribute) and isinstance(f.value, ast.Name) else None
        if method in {"iterrows", "itertuples"}:
            self.add("PERF006", node, f".{method}()")
        elif method == "apply" and any(k.arg == "axis" and isinstance(k.value, ast.Constant)
                                       and k.value.value in (1, "columns") for k in node.keywords):
            self.add("PERF006", node, ".apply(axis=1)")
        if self.loop_depth:
            if method == "pop" and len(node.args) == 1 and isinstance(node.args[0], ast.Constant) and node.args[0].value == 0:
                self.add("PERF002", node, ".pop(0)")
                self.cost(self.n_depth + 1)
            elif method == "insert" and node.args and isinstance(node.args[0], ast.Constant) and node.args[0].value == 0:
                self.add("PERF002", node, ".insert(0, ...)")
                self.cost(self.n_depth + 1)
            elif method in {"index", "count", "remove"} and recv in self.lists and node.args:
                self.add("PERF008", node, f"{recv}.{method}()")
                self.cost(self.n_depth + 1)
        is_sort = (method == "sort" and not node.args) or (isinstance(f, ast.Name) and f.id == "sorted")
        if is_sort:
            target = recv if method == "sort" else (
                node.args[0].id if node.args and isinstance(node.args[0], ast.Name) else None)
            if target and any(target in m for m in self.mutated):
                self.add("PERF007", node, f"`{target}` is re-sorted after growing on every iteration")
            self.cost(self.n_depth + 1, log=True)
        self.generic_visit(node)


def _perf_analyze(nodes, path, args=None) -> _Perf:
    lists, strs = _collect_kinds(nodes, args)
    p = _Perf(path, lists, strs)
    for n in nodes:
        p.visit(n)
    return p


# --------------------------------------------------------------------------------------
# Driver
# --------------------------------------------------------------------------------------

def _shrinks_by_constant(call: ast.Call) -> bool:
    """True for f(n - 1) or f(s[1:]): the sub-problem is only a constant smaller (not halved like n // 2)."""
    for arg in list(call.args) + [k.value for k in call.keywords]:
        for n in ast.walk(arg):
            if isinstance(n, ast.BinOp) and isinstance(n.op, ast.Sub) and isinstance(n.right, ast.Constant):
                return True
            if isinstance(n, ast.Slice) and isinstance(n.lower, ast.Constant) and n.upper is None:
                return True
    return False


def _count_params(args: ast.arguments, is_method: bool) -> int:
    names = [a.arg for a in args.posonlyargs + args.args + args.kwonlyargs]
    if is_method and names and names[0] in {"self", "cls"}:
        names = names[1:]
    return len(names) + (1 if args.vararg else 0) + (1 if args.kwarg else 0)


def _measure(node, qualname: str, path: str, cfg: ComplexityConfig, is_method: bool) -> FunctionMetrics:
    cog = _Cognitive(node.name)
    cog.block(node.body, 0)
    cc = cyclomatic(node.body)
    perf = _perf_analyze(node.body, path, node.args)

    self_calls = sum(1 for n in _scope_walk(node.body)
                     if isinstance(n, ast.Call) and _is_self_call(n, node.name) and _shrinks_by_constant(n))
    exponential = False
    if self_calls >= 2 and not (_decorator_names(node) & MEMO_DECORATORS):
        exponential = True
        perf.add("PERF005", node, f"{node.name}() calls itself {self_calls} times")

    returns = sum(1 for n in _scope_walk(node.body) if isinstance(n, ast.Return))
    length = (getattr(node, "end_lineno", node.lineno) or node.lineno) - node.lineno + 1
    m = FunctionMetrics(
        name=node.name, qualname=qualname, path=path, line=node.lineno,
        end_line=getattr(node, "end_lineno", node.lineno) or node.lineno,
        cyclomatic=cc, cognitive=cog.score, max_nesting=cog.max_nesting, length=length,
        params=_count_params(node.args, is_method), returns=returns,
        big_o=format_big_o(perf.exponent, perf.log, exponential), grade=grade(cog.score),
    )

    def flag(code: str, detail: str) -> None:
        r = CPX_RULES[code]
        m.findings.append(Finding(code, r.severity, path, node.lineno, node.col_offset,
                                  f"{r.title}: {qualname}() {detail}", r.fix))

    if m.cognitive > cfg.max_cognitive:
        flag("CPX001", f"has cognitive complexity {m.cognitive} (limit {cfg.max_cognitive})")
    if m.cyclomatic > cfg.max_cyclomatic:
        flag("CPX002", f"has cyclomatic complexity {m.cyclomatic} (limit {cfg.max_cyclomatic})")
    if m.max_nesting > cfg.max_nesting:
        flag("CPX003", f"nests {m.max_nesting} levels deep (limit {cfg.max_nesting})")
    if m.params > cfg.max_params:
        flag("CPX004", f"takes {m.params} parameters (limit {cfg.max_params})")
    if m.length > cfg.max_length:
        flag("CPX005", f"is {m.length} lines long (limit {cfg.max_length})")
    m.findings.extend(perf.findings)
    return m


def analyze_complexity(tree: ast.Module, path: str, cfg: ComplexityConfig | None = None
                       ) -> tuple[list[FunctionMetrics], list[Finding]]:
    cfg = cfg or ComplexityConfig()
    metrics: list[FunctionMetrics] = []

    def walk(nodes, prefix: str, in_class: bool) -> None:
        for n in nodes:
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
                qual = f"{prefix}{n.name}"
                metrics.append(_measure(n, qual, path, cfg, in_class))
                walk(n.body, qual + ".", False)
            elif isinstance(n, ast.ClassDef):
                walk(n.body, f"{prefix}{n.name}.", True)
            else:
                # functions defined inside if/try/with blocks at this level
                walk([c for c in ast.iter_child_nodes(n) if isinstance(c, ast.stmt)], prefix, in_class)

    walk(tree.body, "", False)

    # module-level script code (outside any function)
    module_perf = _perf_analyze(tree.body, path)
    findings = list(module_perf.findings)
    for m in metrics:
        findings.extend(m.findings)
    findings.sort(key=lambda f: (f.line, f.col, f.rule))
    return metrics, findings
