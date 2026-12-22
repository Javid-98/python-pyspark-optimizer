"""sparkcheck: PySpark anti-pattern detection and Python complexity analysis."""

from .models import Finding, Severity

__all__ = ["Finding", "Severity", "__version__", "measure", "measure_summary", "reset_measurements",
           "run", "todo"]
__version__ = "0.3.0"


def __getattr__(name: str):
    # loaded on first use: measuring runs Spark code, the analyzer never does
    if name in {"measure", "measure_summary", "reset_measurements", "run", "todo"}:
        from . import impact

        return getattr(impact, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
