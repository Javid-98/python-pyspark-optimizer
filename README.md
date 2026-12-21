# sparkcheck: PySpark and Python performance suggestions

sparkcheck reads your PySpark code and suggests faster, safer versions. It catches:

- slow patterns: Python UDFs, `count()` used as an emptiness test, `withColumn` in loops;
- **out-of-memory (OOM) risks**: `collect()`, `toPandas()`, unbounded `collect_list`, broadcasting collected
  data, DataFrames grown in loops, risky memory settings;
- complex or accidentally slow Python: cyclomatic and cognitive complexity, estimated Big-O, git hotspots.

Each suggestion uses your own variable and column names. sparkcheck **only suggests**: it never changes your
files or notebooks. Everything runs **locally**. It reads the syntax tree only, so it needs no Spark cluster,
no account, no network access, and no third-party Python packages.

| Tool | Works in |
|---|---|
| [Command line (CLI)](#1-command-line-windows-macos-linux) | Windows, macOS, Linux. `.py` files and `.ipynb` notebooks |
| [Chrome extension](#2-browser-extension-chrome-and-firefox) | Jupyter, JupyterLab, Databricks, Colab, Kaggle, Fabric/Synapse, Zeppelin |
| [Firefox extension](#2-browser-extension-chrome-and-firefox) | the same notebooks (Firefox 128+) |
| [VS Code extension](#3-vs-code-extension) | `.py` files and Jupyter notebooks in VS Code |

```text
examples/notebook_demo.ipynb#cell2:1:2 warning SPK003 Row-at-a-time Python UDF: clean() can be replaced by built-in functions
  how: Prefer built-ins in pyspark.sql.functions; otherwise use a vectorized @pandas_udf.
  -orders = orders.withColumn("country", clean("country"))
  +orders = orders.withColumn("country", F.when(F.col("country").isNotNull() & ...
```

---

## Setup guide

You need **Python 3.10 or newer** for the CLI and the VS Code extension. Check with `python3 --version`
(Windows: `py --version`). The browser extension needs nothing else installed.

### 1. Command line (Windows, macOS, Linux)

**Option A: pipx (recommended).** This installs the `sparkcheck` command in its own environment.

```bash
pipx install git+https://github.com/Javid-98/python-pyspark-optimizer.git
```

If you don't have pipx: `python3 -m pip install --user pipx && python3 -m pipx ensurepath`
(Windows: `py -m pip install --user pipx` then `py -m pipx ensurepath`). Then open a new terminal.

**Option B: pip, into the current environment** (a virtualenv, or a conda or Databricks environment):

```bash
python3 -m pip install git+https://github.com/Javid-98/python-pyspark-optimizer.git
```

On Windows, use `py -m pip install git+https://github.com/Javid-98/python-pyspark-optimizer.git`.

**Option C: from a clone** (no install, or to develop):

```bash
git clone https://github.com/Javid-98/python-pyspark-optimizer.git
cd python-pyspark-optimizer
python3 -m pip install -e .
```

**Option D: standalone binary.** No Python is needed. Tagged releases attach `sparkcheck-linux-x64`,
`sparkcheck-macos-arm64`, `sparkcheck-macos-x64` and `sparkcheck-windows-x64.exe`, with a `SHA256SUMS.txt`, on the
[Releases page](https://github.com/Javid-98/python-pyspark-optimizer/releases). On macOS and Linux, run `chmod +x` on the file first.

**Use it:**

```bash
sparkcheck check .                 # Spark rules + complexity for a folder
sparkcheck spark jobs/etl.py       # PySpark rules only
sparkcheck spark notebook.ipynb    # notebooks: findings are reported per cell
sparkcheck complexity src/         # complexity + Big-O only
sparkcheck hotspots .              # complex files that change often (needs git)
sparkcheck rules                   # every rule with why / how to fix
sparkcheck check . --format json   # machine-readable output
```

If the `sparkcheck` command isn't found, use `python3 -m sparkcheck ...` (Windows: `py -m sparkcheck ...`).
Colors are turned off automatically when output isn't a terminal, or when `NO_COLOR` is set. Exit code 1 means
there are findings at or above `--fail-on` (default `warning`), which is useful in CI.

### 2. Browser extension (Chrome and Firefox)

The extension isn't in the Chrome Web Store or Firefox Add-ons yet, so you build it once from the repository
(about a minute):

```bash
git clone https://github.com/Javid-98/python-pyspark-optimizer.git
cd python-pyspark-optimizer
python3 scripts/fetch_pyodide.py     # downloads the Pyodide runtime (13 MB) and checks it against SHA256SUMS
python3 scripts/build.py browser     # creates dist/browser/chrome and dist/browser/firefox
```

**Chrome, Edge or Brave:**
1. Open `chrome://extensions` (Edge: `edge://extensions`).
2. Turn on **Developer mode**.
3. Click **Load unpacked** and choose the `dist/browser/chrome` folder.
4. Pin the sparkcheck icon from the puzzle-piece menu.

**Firefox (128 or newer):**
1. Open `about:debugging#/runtime/this-firefox`.
2. Click **Load Temporary Add-on…** and choose `dist/browser/firefox/manifest.json`.

Firefox removes temporary add-ons when it restarts. To install permanently, upload
`dist/browser/sparkcheck-firefox-*.zip` to addons.mozilla.org for signing (it can be unlisted).

**Use it:** open a notebook, then click the sparkcheck icon. The popup lists suggestions by cell. Click a cell
or a line number to jump there. Expand a suggestion to see the reason and the code, then click **Copy**. Tick
"Also show complexity hints" for Python complexity findings.

It reads the code cells from the notebook editor on the page, skipping markdown, `%sql` and `%scala` cells. It
analyzes them together, so a DataFrame defined in cell 1 is tracked in cell 5.

### 3. VS Code extension

```bash
git clone https://github.com/Javid-98/python-pyspark-optimizer.git
cd python-pyspark-optimizer
python3 scripts/build.py vscode
code --install-extension dist/vscode/sparkcheck-0.1.0.vsix
```

If `code` isn't on your PATH, open VS Code, go to the Extensions view, open the `…` menu, choose
**Install from VSIX…**, and pick the file.

Findings appear as underlines in `.py` files and notebooks. Hover one for the suggestion, or use the light bulb
(Ctrl+. / Cmd+.) to **copy** the suggested code. The extension uses the interpreter selected in the
Python extension, then `python3` (or `py -3` on Windows). Set `sparkcheck.pythonPath` to choose another. See
[extensions/vscode/README.md](extensions/vscode/README.md) for all settings.

### 4. pre-commit / CI

```yaml
# .pre-commit-config.yaml
repos:
  - repo: https://github.com/Javid-98/python-pyspark-optimizer
    rev: main            # or a release tag
    hooks:
      - id: sparkcheck
```

In GitHub Actions or any other CI, run `pip install git+https://github.com/Javid-98/python-pyspark-optimizer.git` and then `sparkcheck check . --fail-on warning`.

### Troubleshooting

| Problem | Fix |
|---|---|
| `sparkcheck: command not found` | Use `python3 -m sparkcheck`, or run `pipx ensurepath` and open a new terminal |
| Windows shows `?` instead of symbols | Harmless: the console has no UTF-8. Use Windows Terminal, or `set PYTHONUTF8=1` |
| Browser popup: "No notebook code cells found" | Wait for the notebook to finish loading, then click ↻. If it still happens on a notebook site, please open an issue with the site name |
| Browser popup: "can't read this page" | Browsers block extensions on their own pages (`chrome://`, the extension stores) |
| VS Code: "sparkcheck could not run" | Set `sparkcheck.pythonPath` to a Python 3.10+ interpreter |
| A finding doesn't apply | Add `# sparkcheck: ignore[SPK001]` at the end of the line, or `--ignore SPK001` |

---

## What it detects

**PySpark (SPK)**: the rules apply to files that import `pyspark` or use a Databricks-style `spark` global.
Use `--all-files` to apply them everywhere.

| Code | Detects |
|---|---|
| SPK001 | `collect()` / `collectAsMap()`, including `for row in df.collect()` |
| SPK002 | `toPandas()` |
| SPK003 | Row-at-a-time Python `udf` / `spark.udf.register` |
| SPK004 | `withColumn` inside a loop |
| SPK005 | `df.count() > 0` style emptiness checks |
| SPK006 | `inferSchema=True` |
| SPK007 | `repartition(1)` / `coalesce(1)` |
| SPK008 | `Window.orderBy` without `partitionBy` |
| SPK009 | `crossJoin` / `how="cross"` |
| SPK010 | RDD `groupByKey` |
| SPK011 | `cache()` without `unpersist()` |
| SPK012 | Same DataFrame hit by several actions without caching |
| SPK013 | `orderBy` right before `write` |
| SPK014 | Python lambdas over `df.rdd` |

**Memory / OOM (SPK015–SPK020)**: the usual causes of `java.lang.OutOfMemoryError`, "Container killed by YARN
for exceeding memory limits", `Total size of serialized results ... is bigger than spark.driver.maxResultSize`,
and Python worker crashes:

| Code | Detects | Suggestion |
|---|---|---|
| SPK015 | `collect_list` / `collect_set` / `array_agg` per group (not bounded window frames) | aggregate directly (`count`, `max_by`) or cap to the top N rows per group with a window, using your group keys |
| SPK016 | `sc.broadcast(df.collect())` and other broadcasts of collected data | keep the DataFrame and `join(F.broadcast(small))` |
| SPK017 | `df = df.union(...)` / `.join(...)` inside a loop (growing plan → driver OOM / StackOverflowError) | `spark.read.parquet(*paths)` in one call, or `.localCheckpoint()` every N iterations |
| SPK018 | risky settings: `spark.driver.maxResultSize=0`; broadcast threshold over 1 GB; adaptive execution / skew join off; Arrow batch size over 100k; ≤ 8 shuffle partitions; `spark.conf.set("spark.executor.memory", ...)` and other settings that can't be changed at runtime | a safe value, or where to set it instead |
| SPK019 | `groupBy().applyInPandas()` / grouped `apply`: each whole group sits in one Python worker | a query that lists your biggest groups first, plus the memory settings that apply |
| SPK020 | `persist(StorageLevel.MEMORY_ONLY)` | `MEMORY_AND_DISK` |

SPK001 (`collect`), SPK002 (`toPandas`), SPK007 (`coalesce(1)`), SPK008 (window without partition), SPK009 (cross
join), SPK010 (`groupByKey`) and SPK011 (cache never released) are memory risks too.

### Code-specific suggestions

Each Spark finding includes a suggestion built from your code: your variable names, your columns, your
arguments. It is shown as a `-`/`+` preview or as suggested code. sparkcheck only suggests and never changes
your files.

| Rule | Suggestion |
|---|---|
| SPK005 | `if df.count() > 0` → `if not df.isEmpty()` (also `== 0`, `>= 1`, `if df.count():`…) |
| SPK010 | `groupByKey().mapValues(sum/len/max/min)` → the equivalent `reduceByKey(...)` |
| SPK003 | Python UDF → built-in functions at each call site (`upper/lower/strip/replace`, slicing, `len`, `round(x)`, arithmetic, f-strings, `if/elif/else`, `x if c else y`, `is None`, `in (...)`), cast to the UDF's return type. Anything without an exact equivalent gets a `@pandas_udf` suggestion instead |
| SPK004 | `for c in cols: df = df.withColumn(n, e)` → `df = df.withColumns({n: e for c in cols})` |
| SPK012 | add `.cache()` to the DataFrame's assignment (or `df.cache()` before the first action) |
| SPK011 | `df.unpersist()` after the last use (not if the DataFrame is returned) |
| SPK013 | `orderBy` before `write` → `sortWithinPartitions` |
| SPK001 | `for row in df.collect()` → `df.toLocalIterator()` |
| SPK002/006/007/008/009/014 | suggested code, e.g. `df.rdd.map(lambda r: (r.a, r.b))` → `df.select("a", "b")` |

**Verified on real Spark.** `tests/test_spark_equivalence.py` runs each original snippet and its suggested
version on the same data (nulls, empty strings, tabs, `\xa0` and other Unicode whitespace, emoji, negative
numbers) and checks that the results match. It also checks the memory rules' claims, for example that
`spark.conf.set("spark.executor.memory", ...)` really fails with `CANNOT_MODIFY_CONFIG`, and that
`localCheckpoint()` keeps the rows while cutting the plan. It passes on Spark 3.5.1 and 4.3.0. These checks led to two decisions:
- `str.title()` and `round(x, digits)` are not translated, because Spark's `initcap`/`bround` give different
  results (`O'neil` vs `O'Neil`, 0.4 vs 0.3).
- `strip()` uses a regex that matches exactly the whitespace Python strips.

Where a translation is close but not identical (for example, booleans inside f-strings print as `true` instead
of `True`), the suggestion says so. Some suggestions need Spark 3.3+ (`isEmpty`, `withColumns`).

```bash
pip install pyspark && pytest tests/test_spark_equivalence.py   # skipped when pyspark is missing
```

**Performance / Big-O (PERF)**: list membership in loops, `pop(0)`, string concatenation in loops, nested loops
over the same data, exponential recursion without memoization, `iterrows`/`apply(axis=1)`, re-sorting a growing
list, and linear `index/count/remove` in loops.

**Complexity (CPX)**: cognitive > 15, cyclomatic > 10, nesting > 4, parameters > 6, length > 80 lines.
All limits are configurable (`--max-cognitive` etc.). Grades A–F come from cognitive complexity.

## Controls

- `# sparkcheck: ignore` or `# sparkcheck: ignore[SPK001,PERF003]` at the end of a line silences findings on that line.
- `--select SPK,PERF001` / `--ignore CPX005` filter by code or prefix.
- `--format json` produces machine-readable output for editors and CI.
- `--fail-on {info,warning,error,never}` sets the exit code for CI. The default fails on warnings.
- `--no-fixes` hides the advice and suggested code.

## Privacy: everything runs locally

sparkcheck gives **suggestions only**. It never edits your files or notebooks.

- **CLI**: no network code at all. Python standard library only.
- **Browser extensions**: the analyzer is Python compiled to WebAssembly
  ([Pyodide](https://pyodide.org)) and is **bundled inside the extension**. Nothing is fetched at
  runtime. The extension's content security policy has `connect-src 'self'`, so the browser itself
  blocks every network request the extension could make.
  - Permissions: `activeTab` + `scripting` only, with no host permissions. The extension can read a
    page only after you click its button, and only that tab.
  - It reads the code cells from the notebook editor and shows results in the popup. It does not
    store, send or change anything.
  - Pyodide files are checked against `vendor/pyodide/SHA256SUMS`, so anyone can compare them with
    the official release.
- **VS Code**: runs the bundled package with your own Python, in isolated mode (`-I`). In untrusted
  workspaces it only uses an interpreter from your user settings.

## Limits (heuristics, by design)

Python is dynamically typed, so the Spark rules match method names. For example, `x.collect()` is assumed to be a
DataFrame. Big-O is an estimate in terms of the size of what is looped over. Treat findings as review prompts, and
suppress the ones that don't apply.

## Development

```bash
python -m pytest                                   # analyzer, CLI, API (Spark tests skip without pyspark)
node --test extensions/vscode/test/extension.test.js
python scripts/build.py all
```

CI (`.github/workflows/ci.yml`) runs the tests on Windows, macOS and Linux with Python 3.10–3.14, plus the
Spark equivalence tests on a real Spark. Tagging `v*` runs `release.yml`, which builds the wheel,
standalone binaries for each OS (PyInstaller), the browser zips and the `.vsix`.

Layout: `spark_rules.py` (SPK), `complexity.py` (metrics, PERF, CPX), `hotspots.py`, `analyzer.py` (glue,
suppressions, notebook line mapping), `report.py`, `cli.py`, `api.py` (JSON interface used by the extensions).
