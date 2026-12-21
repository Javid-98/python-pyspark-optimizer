"""Translate simple Python UDF bodies into built-in pyspark.sql.functions expressions.

    @udf(StringType())
    def norm(code):
        return code.strip().upper() if code else None

becomes

    F.when(F.col("code").isNotNull() & (F.col("code") != ""), F.upper(F.trim(F.col("code"))))

Only constructs with a faithful Spark equivalent are translated; anything else raises
``Untranslatable`` and the caller falls back to generic advice. The result is a *template*
with ``__ARG0__``, ``__ARG1__``... placeholders for the UDF's parameters.
"""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass


class Untranslatable(Exception):
    pass


STR_KINDS = {"str", "lit_str"}
LIT_KINDS = {"lit_str", "lit_num", "lit_bool", "lit_none"}

# Python str method -> pyspark.sql.functions name (all take the column as their only argument)
STR_FUNCS = {"upper": "upper", "lower": "lower"}
# Python's str.strip() removes every character for which str.isspace() is true. Java's (?U)\s covers the
# Unicode White_Space set; \x1c-\x1f are the extra separators Python also treats as whitespace.
_WS = r"[\s\x1c-\x1f]"
STRIP_PATTERNS = {"strip": rf"(?U)^{_WS}+|{_WS}+\z", "lstrip": rf"(?U)^{_WS}+", "rstrip": rf"(?U){_WS}+\z"}
NOT_EQUIVALENT = {
    "title": "str.title() capitalizes after any non-letter; Spark's initcap only after spaces",
    "capitalize": "str.capitalize() has no exact Spark equivalent",
}
STR_METHOD_HINTS = set(STR_FUNCS) | set(STRIP_PATTERNS) | set(NOT_EQUIVALENT) | {"replace", "startswith", "endswith"}

# Spark DataType class / DDL name -> cast target
TYPE_NAMES = {
    "StringType": "string", "IntegerType": "int", "LongType": "bigint", "DoubleType": "double",
    "FloatType": "float", "BooleanType": "boolean", "ShortType": "smallint",
    "string": "string", "str": "string", "int": "int", "integer": "int", "bigint": "bigint", "long": "bigint",
    "double": "double", "float": "float", "boolean": "boolean", "bool": "boolean", "smallint": "smallint",
}


@dataclass
class Expr:
    code: str
    kind: str  # "col" (unknown type), "str", "num", "bool", or a literal kind in LIT_KINDS
    is_when: bool = False  # a bare F.when(...)... chain that more .when() clauses can extend


def str_literal(value: str, quote: str = "'") -> str:
    """repr() of a string, using the requested quote character when possible."""
    r = repr(value)
    if quote == '"' and r.startswith("'") and '"' not in value:
        r = '"' + r[1:-1].replace("\\'", "'") + '"'
    return r


def _strip_parens(code: str) -> str:
    if not (code.startswith("(") and code.endswith(")")):
        return code
    depth = 0
    for i, ch in enumerate(code):
        depth += ch == "("
        depth -= ch == ")"
        if depth == 0 and i < len(code) - 1:
            return code  # the first paren closes before the end: not one wrapping group
    return code[1:-1]


def placeholder(i: int) -> str:
    return f"__ARG{i}__"


def return_type(node: ast.AST | None) -> str | None:
    """`StringType()` / `T.IntegerType()` / `"int"` -> cast target; None if unknown."""
    if node is None:
        return "string"  # Spark's default UDF return type
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return TYPE_NAMES.get(node.value.strip().lower())
    if isinstance(node, ast.Call):
        f = node.func
        name = f.attr if isinstance(f, ast.Attribute) else getattr(f, "id", None)
        return TYPE_NAMES.get(name or "")
    return None


class Translator:
    def __init__(self, F: str, params: list[str], body_nodes: list[ast.AST], quote: str = "'"):
        self.F = F
        self.quote = quote
        self.q = lambda v: str_literal(v, quote)  # noqa: E731
        self.notes: list[str] = []  # places where the translation is close to Python but not identical
        kinds = self._infer_param_kinds(params, body_nodes)
        self.env = {p: Expr(placeholder(i), kinds[p]) for i, p in enumerate(params)}

    # -- entry points --------------------------------------------------------------
    def function(self, fn: ast.FunctionDef | ast.Lambda, target_type: str | None) -> str:
        if isinstance(fn, ast.Lambda):
            result = self.expr(fn.body, self.env)
        else:
            result = self.block(fn.body, dict(self.env))
        return self._cast(result, target_type)

    # -- statements ----------------------------------------------------------------
    def block(self, stmts: list[ast.stmt], env: dict[str, Expr], tail: list[ast.stmt] | None = None) -> Expr:
        """Translate statements; `tail` is what runs if they fall through (code after an if without return)."""
        tail = tail or []
        stmts = list(stmts)
        if stmts and isinstance(stmts[0], ast.Expr) and isinstance(stmts[0].value, ast.Constant) \
                and isinstance(stmts[0].value.value, str):
            stmts = stmts[1:]  # docstring
        for i, s in enumerate(stmts):
            if isinstance(s, ast.Assign) and len(s.targets) == 1 and isinstance(s.targets[0], ast.Name):
                env = {**env, s.targets[0].id: self.expr(s.value, env)}
                continue
            if isinstance(s, ast.Return):
                return self.expr(s.value, env) if s.value is not None else Expr(f"{self.F}.lit(None)", "lit_none")
            if isinstance(s, ast.If):
                rest = stmts[i + 1:] + tail
                then = self.block(s.body, env, rest)
                other = self.block(s.orelse, env, rest) if s.orelse else self.block(rest, env)
                return self._when(self.truthy(self.expr(s.test, env)), then, other)
            if isinstance(s, ast.Pass):
                continue
            raise Untranslatable(type(s).__name__)
        if tail:
            return self.block(tail, env)
        raise Untranslatable("no return")

    # -- expressions ---------------------------------------------------------------
    def expr(self, n: ast.AST, env: dict[str, Expr]) -> Expr:  # noqa: C901 - a dispatch table
        F = self.F
        if isinstance(n, ast.Name):
            if n.id in env:
                return env[n.id]
            raise Untranslatable(f"free name {n.id}")
        if isinstance(n, ast.Constant):
            v = n.value
            if v is None:
                return Expr(f"{F}.lit(None)", "lit_none")
            if isinstance(v, bool):
                return Expr(repr(v), "lit_bool")
            if isinstance(v, str):
                return Expr(self.q(v), "lit_str")
            if isinstance(v, (int, float)):
                return Expr(repr(v), "lit_num")
            raise Untranslatable("constant")
        if isinstance(n, ast.Call):
            return self._call(n, env)
        if isinstance(n, ast.Subscript):
            return self._subscript(n, env)
        if isinstance(n, ast.BinOp):
            return self._binop(n, env)
        if isinstance(n, ast.JoinedStr):
            parts = []
            for v in n.values:
                if isinstance(v, ast.Constant):
                    parts.append(f"{F}.lit({self.q(v.value)})")
                elif isinstance(v, ast.FormattedValue) and v.format_spec is None and v.conversion == -1:
                    e = self.expr(v.value, env)
                    if e.kind not in STR_KINDS:
                        self._note("non-string values in f-strings are formatted by Spark "
                                   "(e.g. true vs True, 1.0E20 vs 1e+20)")
                    text = self.col(e) if e.kind in STR_KINDS else f'{self.col(e)}.cast("string")'
                    parts.append(f"{F}.coalesce({text}, {F}.lit({self.q('None')}))")  # f"{None}" == "None"
                else:
                    raise Untranslatable("f-string format")
            return Expr(f"{F}.concat({', '.join(parts)})", "str")
        if isinstance(n, ast.Compare):
            return self._compare(n, env)
        if isinstance(n, ast.BoolOp):
            op = " & " if isinstance(n.op, ast.And) else " | "
            return Expr("(" + op.join(self.truthy(self.expr(v, env)) for v in n.values) + ")", "bool")
        if isinstance(n, ast.UnaryOp):
            e = self.expr(n.operand, env)
            if isinstance(n.op, ast.Not):
                return Expr(f"~{self.truthy(e)}", "bool")
            if isinstance(n.op, ast.USub):
                return Expr(f"(-{e.code})", "num" if e.kind != "lit_num" else "lit_num")
            raise Untranslatable("unary op")
        if isinstance(n, ast.IfExp):
            return self._when(self.truthy(self.expr(n.test, env)), self.expr(n.body, env), self.expr(n.orelse, env))
        raise Untranslatable(type(n).__name__)

    def _call(self, n: ast.Call, env) -> Expr:
        F = self.F
        if n.keywords:
            raise Untranslatable("keyword args")
        f = n.func
        if isinstance(f, ast.Attribute):
            recv = self.expr(f.value, env)
            m = f.attr
            if m in STR_FUNCS and not n.args:
                return Expr(f"{F}.{STR_FUNCS[m]}({self.col(recv)})", "str")
            if m in STRIP_PATTERNS and not n.args:
                pattern = f"r{self.quote}{STRIP_PATTERNS[m]}{self.quote}"
                return Expr(f"{F}.regexp_replace({self.col(recv)}, {pattern}, {self.q('')})", "str")
            if m in NOT_EQUIVALENT:
                raise Untranslatable(NOT_EQUIVALENT[m])
            if m == "replace" and len(n.args) == 2 and all(_is_str(a) for a in n.args):
                old, new = n.args[0].value, n.args[1].value
                new = new.replace("\\", "\\\\").replace("$", "\\$")
                return Expr(f"{F}.regexp_replace({self.col(recv)}, {self.q(re.escape(old))}, {self.q(new)})", "str")
            if m in {"startswith", "endswith"} and len(n.args) == 1 and _is_str(n.args[0]):
                return Expr(f"{self.col(recv)}.{m}({self.q(n.args[0].value)})", "bool")
            raise Untranslatable(f"method {m}")
        if isinstance(f, ast.Name):
            args = [self.expr(a, env) for a in n.args]
            name = f.id
            if name == "len" and len(args) == 1:
                return Expr(f"{F}.length({self.col(args[0])})", "num")
            if name == "abs" and len(args) == 1:
                return Expr(f"{F}.abs({self.col(args[0])})", "num")
            if name == "round" and len(args) == 1:
                # Python rounds half to even, like Spark's bround (round is HALF_UP). With no digits the
                # only ties are exact .5 values, which floats represent exactly, so the two agree.
                return Expr(f"{F}.bround({self.col(args[0])})", "num")
            if name == "round":
                raise Untranslatable("round(x, digits): Python rounds the exact binary float "
                                     "(round(0.35, 1) == 0.3), Spark rounds the decimal (0.4)")
            casts = {"int": "int", "float": "double", "str": "string", "bool": None}
            if name in casts and len(args) == 1:
                if name == "bool":
                    return Expr(self.truthy(args[0]), "bool")
                kind = "str" if name == "str" else "num"
                return Expr(f'{self.col(args[0])}.cast("{casts[name]}")', kind)
            if name in {"min", "max"} and len(args) >= 2:
                fn = "least" if name == "min" else "greatest"
                return Expr(f"{F}.{fn}({', '.join(self.col(a) for a in args)})", "num")
        raise Untranslatable("call")

    def _subscript(self, n: ast.Subscript, env) -> Expr:
        base = self.col(self.expr(n.value, env))
        s = n.slice
        if isinstance(s, ast.Slice) and s.step is None:
            lo = _nonneg_int(s.lower, default=0)
            hi = _nonneg_int(s.upper, default=None)
            if lo is not None and hi is not None and hi >= lo:
                return Expr(f"{self.F}.substring({base}, {lo + 1}, {hi - lo})", "str")
        idx = _nonneg_int(s, default=None)
        if idx is not None:
            return Expr(f"{self.F}.substring({base}, {idx + 1}, 1)", "str")
        raise Untranslatable("subscript")

    def _binop(self, n: ast.BinOp, env) -> Expr:
        left, right = self.expr(n.left, env), self.expr(n.right, env)
        if isinstance(n.op, ast.Add) and (left.kind in STR_KINDS or right.kind in STR_KINDS):
            return Expr(f"{self.F}.concat({self.col(left)}, {self.col(right)})", "str")
        if left.kind in STR_KINDS or right.kind in STR_KINDS:
            raise Untranslatable("string arithmetic")
        ops = {ast.Add: "+", ast.Sub: "-", ast.Mult: "*", ast.Div: "/", ast.Mod: "%"}
        if type(n.op) in ops:
            return Expr(f"({left.code} {ops[type(n.op)]} {right.code})", "num")
        if isinstance(n.op, ast.FloorDiv):
            return Expr(f"{self.F}.floor({self.col(left)} / {right.code})", "num")
        if isinstance(n.op, ast.Pow):
            return Expr(f"{self.F}.pow({self.col(left)}, {right.code})", "num")
        raise Untranslatable("operator")

    def _compare(self, n: ast.Compare, env) -> Expr:
        parts = []
        left = self.expr(n.left, env)
        for op, comp in zip(n.ops, n.comparators):
            if isinstance(op, (ast.Is, ast.IsNot)) and isinstance(comp, ast.Constant) and comp.value is None:
                parts.append(f"{self.col(left)}.{'isNull' if isinstance(op, ast.Is) else 'isNotNull'}()")
                continue
            if isinstance(op, (ast.In, ast.NotIn)) and isinstance(comp, (ast.Tuple, ast.List, ast.Set)) \
                    and all(isinstance(e, ast.Constant) for e in comp.elts):
                values = ", ".join(self.q(e.value) if isinstance(e.value, str) else repr(e.value) for e in comp.elts)
                isin = f"{self.col(left)}.isin({values})"
                parts.append(isin if isinstance(op, ast.In) else f"~{isin}")
                continue
            symbols = {ast.Eq: "==", ast.NotEq: "!=", ast.Lt: "<", ast.LtE: "<=", ast.Gt: ">", ast.GtE: ">="}
            if type(op) not in symbols:
                raise Untranslatable("comparison")
            right = self.expr(comp, env)
            parts.append(f"({self.col(left)} {symbols[type(op)]} {right.code})")
            left = right
        return Expr(parts[0] if len(parts) == 1 else "(" + " & ".join(parts) + ")", "bool")

    # -- helpers -------------------------------------------------------------------
    def col(self, e: Expr) -> str:
        return f"{self.F}.lit({e.code})" if e.kind in LIT_KINDS - {"lit_none"} else e.code

    def truthy(self, e: Expr) -> str:
        """Python truthiness of a value, as a boolean Column expression."""
        if e.kind == "bool":
            return e.code
        if e.kind == "str":
            return f'({e.code}.isNotNull() & ({e.code} != ""))'
        if e.kind == "num":
            return f"({e.code}.isNotNull() & ({e.code} != 0))"
        if e.kind == "col":
            self._note("`if x` on a column of unknown type is translated as x.isNotNull(); "
                       "Python would also treat 0 and \"\" as false")
            return f"{e.code}.isNotNull()"
        raise Untranslatable("constant condition")

    def _note(self, text: str) -> None:
        if text not in self.notes:
            self.notes.append(text)

    def _when(self, cond: str, then: Expr, other: Expr) -> Expr:
        kind = then.kind if then.kind not in LIT_KINDS else other.kind
        kind = {"lit_str": "str", "lit_num": "num", "lit_bool": "bool", "lit_none": "col"}.get(kind, kind)
        code = f"{self.F}.when({_strip_parens(cond)}, {self.col(then)})"
        if other.is_when:  # F.when(a, x).when(b, y).otherwise(z) instead of nesting
            code += other.code[len(self.F):]
        elif other.kind != "lit_none":
            code += f".otherwise({self.col(other)})"
        return Expr(code, kind, is_when=True)

    def _cast(self, e: Expr, target: str | None) -> str:
        code = self.col(e)
        if target is None:
            return code
        if target == "string" and e.kind in STR_KINDS:
            return code
        if target == "boolean" and e.kind == "bool":
            return code
        return f'{code}.cast("{target}")'

    @staticmethod
    def _infer_param_kinds(params: list[str], nodes: list[ast.AST]) -> dict[str, str]:
        kinds = {p: "col" for p in params}
        for root in nodes:
            for n in ast.walk(root):
                if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and isinstance(n.func.value, ast.Name) \
                        and n.func.value.id in kinds and n.func.attr in STR_METHOD_HINTS:
                    kinds[n.func.value.id] = "str"
                elif isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "len" and n.args \
                        and isinstance(n.args[0], ast.Name) and n.args[0].id in kinds:
                    kinds[n.args[0].id] = "str"
                elif isinstance(n, ast.Subscript) and isinstance(n.value, ast.Name) and n.value.id in kinds:
                    kinds[n.value.id] = "str"
                elif isinstance(n, ast.BinOp) and isinstance(n.op, (ast.Sub, ast.Mult, ast.Div, ast.Mod, ast.Pow)):
                    for side in (n.left, n.right):
                        if isinstance(side, ast.Name) and side.id in kinds and kinds[side.id] == "col":
                            kinds[side.id] = "num"
        return kinds


def _is_str(n: ast.AST) -> bool:
    return isinstance(n, ast.Constant) and isinstance(n.value, str)


def _nonneg_int(n: ast.AST | None, default):
    if n is None:
        return default
    if isinstance(n, ast.Constant) and type(n.value) is int and n.value >= 0:
        return n.value
    return None


def translate_udf(fn: ast.FunctionDef | ast.Lambda, F: str, target_type: str | None,
                  quote: str = "'") -> tuple[str, bool]:
    """Return (template, notes). Raises Untranslatable."""
    params = [a.arg for a in fn.args.args]
    if fn.args.vararg or fn.args.kwarg or fn.args.kwonlyargs or fn.args.defaults:
        raise Untranslatable("signature")
    body = [fn.body] if isinstance(fn, ast.Lambda) else fn.body
    t = Translator(F, params, body, quote)
    return t.function(fn, target_type), t.notes
