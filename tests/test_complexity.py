from __future__ import annotations

import ast
import textwrap
from pathlib import Path

from sparkcheck.analyzer import Options, analyze_file, analyze_text
from sparkcheck.complexity import ComplexityConfig, analyze_complexity, format_big_o

EXAMPLE = Path(__file__).parent.parent / "examples" / "slow_python.py"


def metrics(src: str, cfg: ComplexityConfig | None = None):
    tree = ast.parse(textwrap.dedent(src))
    ms, findings = analyze_complexity(tree, "t.py", cfg)
    return {m.qualname: m for m in ms}, [f.rule for f in findings]


def test_simple_function_is_trivial():
    ms, found = metrics("def f(x):\n    return x + 1\n")
    m = ms["f"]
    assert (m.cyclomatic, m.cognitive, m.max_nesting, m.big_o, m.grade) == (1, 0, 0, "O(1)", "A")
    assert found == []


def test_cyclomatic_counts_branches_and_boolops():
    src = """
    def f(a, b, c):
        if a and b:
            return 1
        elif c:
            return 2
        for x in a:
            pass
        return 3
    """
    ms, _ = metrics(src)
    # 1 + if + and + elif + for
    assert ms["f"].cyclomatic == 5


def test_cognitive_penalizes_nesting():
    flat = """
    def f(a, b, c):
        if a:
            pass
        if b:
            pass
        if c:
            pass
    """
    nested = """
    def f(a, b, c):
        if a:
            if b:
                if c:
                    pass
    """
    assert metrics(flat)[0]["f"].cognitive == 3
    assert metrics(nested)[0]["f"].cognitive == 1 + 2 + 3
    assert metrics(nested)[0]["f"].max_nesting == 3


def test_elif_and_else_cost_one_each():
    src = """
    def f(x):
        if x == 1:
            return 1
        elif x == 2:
            return 2
        else:
            return 3
    """
    assert metrics(src)[0]["f"].cognitive == 3


def test_nested_functions_and_methods_measured_separately():
    src = """
    class A:
        def m(self, a, b):
            def inner(x):
                if x:
                    return 1
            return inner
    """
    ms, _ = metrics(src)
    assert set(ms) == {"A.m", "A.m.inner"}
    assert ms["A.m"].cognitive == 0
    assert ms["A.m"].params == 2  # self excluded
    assert ms["A.m.inner"].cognitive == 1
    assert ms["A.m"].cyclomatic == 1  # inner's branch is not counted in the outer function


def test_big_o_from_loops():
    src = """
    def one(xs):
        for x in xs:
            pass

    def two(xs):
        for x in xs:
            for y in ys:
                pass

    def const(xs):
        for i in range(10):
            pass

    def srt(xs):
        return sorted(xs)
    """
    ms, _ = metrics(src)
    assert ms["one"].big_o == "O(n)"
    assert ms["two"].big_o == "O(n²)"
    assert ms["const"].big_o == "O(1)"
    assert ms["srt"].big_o == "O(n log n)"


def test_format_big_o():
    assert format_big_o(0, False) == "O(1)"
    assert format_big_o(4, False) == "O(n^4)"
    assert format_big_o(2, True) == "O(n² log n)"
    assert format_big_o(1, False, exponential=True) == "O(2^n)"


def test_membership_on_list_in_loop():
    src = """
    def f(items):
        seen = []
        for i in items:
            if i in seen:
                pass
            seen.append(i)
    """
    ms, found = metrics(src)
    assert "PERF001" in found
    assert ms["f"].big_o == "O(n²)"


def test_membership_on_set_is_fine():
    src = """
    def f(items):
        seen = set()
        for i in items:
            if i in seen:
                pass
    """
    assert "PERF001" not in metrics(src)[1]


def test_name_reassigned_to_set_is_not_treated_as_list():
    src = """
    def f(items):
        seen = []
        seen = set(seen)
        for i in items:
            if i in seen:
                pass
    """
    assert "PERF001" not in metrics(src)[1]


def test_memoized_recursion_is_fine():
    src = """
    from functools import lru_cache

    @lru_cache(maxsize=None)
    def fib(n):
        return n if n < 2 else fib(n - 1) + fib(n - 2)
    """
    ms, found = metrics(src)
    assert "PERF005" not in found
    assert ms["fib"].big_o != "O(2^n)"


def test_thresholds_produce_cpx_findings():
    src = "def f(a, b, c, d, e, g, h):\n    return 1\n"
    assert "CPX004" in metrics(src)[1]
    assert "CPX004" not in metrics(src, ComplexityConfig(max_params=10))[1]


def test_module_level_loops_are_checked():
    found = [f.rule for f in analyze_text("q = [1, 2]\nwhile q:\n    q.pop(0)\n").findings]
    assert "PERF002" in found


def test_example_file():
    report = analyze_file(str(EXAMPLE), Options(spark=False))
    by_name = {m.qualname: m for m in report.functions}
    found = {f.rule for f in report.findings}
    assert {"PERF001", "PERF002", "PERF003", "PERF004", "PERF005", "PERF006", "PERF007",
            "CPX001", "CPX002", "CPX003", "CPX004"} <= found
    assert by_name["find_duplicates"].big_o == "O(n²)"
    assert by_name["closest_pair"].big_o == "O(n²)"
    assert by_name["fib"].big_o == "O(2^n)"
    assert by_name["top_k_each_step"].big_o == "O(n² log n)"
    assert by_name["classify"].grade in "DEF"


def test_syntax_error_is_reported():
    report = analyze_text("def f(:\n")
    assert [f.rule for f in report.findings] == ["E999"]


def test_tree_walk_recursion_is_not_exponential():
    src = """
    def depth(node):
        if node is None:
            return 0
        return 1 + max(depth(node.left), depth(node.right))

    def merge_sort(xs):
        if len(xs) < 2:
            return xs
        mid = len(xs) // 2
        return merge(merge_sort(xs[:mid]), merge_sort(xs[mid:]))
    """
    ms, found = metrics(src)
    assert "PERF005" not in found
    assert ms["depth"].big_o != "O(2^n)"


def test_constant_shrink_recursion_is_exponential():
    src = """
    def lcs(a, b):
        if not a or not b:
            return 0
        return max(lcs(a[1:], b), lcs(a, b[1:]))
    """
    assert "PERF005" in metrics(src)[1]


def test_sorting_an_unrelated_list_in_loop_is_not_flagged():
    src = """
    def f(groups):
        out = []
        for g in groups:
            out.append(sorted(g.items))
        return out
    """
    assert "PERF007" not in metrics(src)[1]
