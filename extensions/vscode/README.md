# sparkcheck for VS Code

Underlines slow PySpark patterns and complex Python code in `.py` files and Jupyter notebooks.
Hover an underline to see the suggestion, built from your own code:

```diff
-if orders.count() > 0:
+if not orders.isEmpty():
```

The light bulb offers **Copy suggestion**. sparkcheck never edits your code.

## Runs locally

- The analyzer is bundled in the extension and runs with **your** Python 3.10+. There is no server,
  no telemetry, and no network access.
- Python starts in isolated mode (`-I`), so files in your workspace can't replace the standard library.
- In untrusted workspaces, sparkcheck only uses an interpreter from your *user* settings. It never
  uses one picked by the workspace.

## Settings

| Setting | Default | |
|---|---|---|
| `sparkcheck.pythonPath` | *(empty)* | Interpreter to use. When empty: the Python extension's selected interpreter, else `python3` (`py -3` on Windows). |
| `sparkcheck.complexity` | `true` | Also show complexity / Big-O hints. |
| `sparkcheck.sparkRulesEverywhere` | `false` | Apply Spark rules to files that don't import pyspark. |
| `sparkcheck.runOn` | `type` | `type` (debounced) or `save`. |

Commands: **sparkcheck: Check current file or notebook**, **sparkcheck: Clear suggestions**.

Notebook cells are analyzed together, so a DataFrame created in one cell is tracked in later cells.
Databricks notebooks exported as `.py` (`# COMMAND ----------`) work as ordinary files.
