# sparkcheck: PySpark and Python performance suggestions

sparkcheck reads your PySpark code and suggests faster, safer versions. It catches:

- slow patterns: Python UDFs, `count()` used as an emptiness test, `withColumn` in loops;
- **out-of-memory (OOM) risks**: `collect()`, `toPandas()`, unbounded `collect_list`, broadcasting collected
  data, DataFrames grown in loops, risky memory settings;
- **techniques from *High Performance Spark* (2nd ed.)**: joins without an equality key, aggregating after a
  join instead of before, partitions loaded into memory, connections or models created per record, "reductions"
  that build lists, SQL built with f-strings ([examples](examples/high_performance_spark.py));
- complex or accidentally slow Python: cyclomatic and cognitive complexity, estimated Big-O, git hotspots.

Each suggestion uses your own variable and column names. sparkcheck **only suggests**: it never changes your
files or notebooks. Everything runs **locally**. It reads the syntax tree only, so it needs no Spark cluster,
no account, no network access, and no third-party Python packages.

| Tool | Works in |
|---|---|
| [Command line (CLI)](#1-command-line-windows-macos-linux) | Windows, macOS, Linux. `.py` files and `.ipynb` notebooks |
| [Chrome extension](#2-browser-extension-chrome-and-firefox) | Jupyter (Notebook and JupyterLab), Databricks, Google Colab |
| [Firefox extension](#2-browser-extension-chrome-and-firefox) | the same notebooks (Firefox 128+) |
| [VS Code extension](#3-vs-code-extension) | `.py` files and Jupyter notebooks in VS Code |

```text
examples/notebook_demo.ipynb#cell2:1:2 warning SPK003 Row-at-a-time Python UDF: clean() can be replaced by built-in functions
  how: Prefer built-ins in pyspark.sql.functions; otherwise use a vectorized @pandas_udf.
  -orders = orders.withColumn("country", clean("country"))
  +orders = orders.withColumn("country", F.when(F.col("country").isNotNull() & ...
```

> **New version? Download it again.** sparkcheck never updates itself and never connects to the internet, so
> a new release reaches you only when you install it. Watch the repository (**Watch → Custom → Releases**) to be
> told about new versions, then follow [Updating to a new release](#updating-to-a-new-release).

---

## Setup guide

Everything is on the [latest release](https://github.com/Javid-98/python-pyspark-optimizer/releases/latest). Pick what you need:

| You want | Download | Needs |
|---|---|---|
| CLI, no Python | `sparkcheck-windows-x64.exe`, `sparkcheck-macos-arm64` (Apple Silicon), `sparkcheck-macos-x64` (Intel), `sparkcheck-linux-x64` | nothing |
| CLI with pip / pipx | `sparkcheck-<version>-py3-none-any.whl`, or install from GitHub (below) | Python 3.10+ |
| Chrome / Edge / Brave | `sparkcheck-chrome-<version>.zip` | nothing |
| Firefox 128+ | `sparkcheck-firefox-<version>.zip` | nothing |
| VS Code | `sparkcheck-<version>.vsix` | Python 3.10+ |

Every file is listed with its SHA-256 in `SHA256SUMS.txt` on the release. To check a download:
`shasum -a 256 <file>` (macOS), `sha256sum <file>` (Linux) or `Get-FileHash <file>` (Windows PowerShell).

### 1. Command line (Windows, macOS, Linux)

**Option A: standalone program (no Python needed).**

macOS (Apple Silicon; use `sparkcheck-macos-x64` on Intel Macs):

```bash
curl -L -o sparkcheck https://github.com/Javid-98/python-pyspark-optimizer/releases/latest/download/sparkcheck-macos-arm64
chmod +x sparkcheck
sudo mv sparkcheck /usr/local/bin/
sparkcheck --help
```

Linux:

```bash
curl -L -o sparkcheck https://github.com/Javid-98/python-pyspark-optimizer/releases/latest/download/sparkcheck-linux-x64
chmod +x sparkcheck
mkdir -p ~/.local/bin && mv sparkcheck ~/.local/bin/    # make sure ~/.local/bin is on your PATH
sparkcheck --help
```

Windows:
1. Download `sparkcheck-windows-x64.exe` from the [latest release](https://github.com/Javid-98/python-pyspark-optimizer/releases/latest).
2. Rename it to `sparkcheck.exe` and put it in a folder on your PATH, or run it from where it is.
3. Run `sparkcheck --help` in PowerShell or Command Prompt.

The programs aren't code-signed yet, so the first run may be blocked:
- **macOS** blocks a file downloaded in a **browser**, with "cannot be opened because the developer cannot be
  verified". Run `xattr -d com.apple.quarantine sparkcheck`, or click **Open Anyway** in System Settings →
  Privacy & Security. Files downloaded with `curl` aren't blocked.
- **Windows** SmartScreen says "Windows protected your PC". Click **More info**, then **Run anyway**.

**Option B: pipx** (Python 3.10+). This installs the `sparkcheck` command in its own environment:

```bash
pipx install git+https://github.com/Javid-98/python-pyspark-optimizer.git@v0.3.0
```

If you don't have pipx: `python3 -m pip install --user pipx && python3 -m pipx ensurepath`
(Windows: `py -m pip install --user pipx` then `py -m pipx ensurepath`). Then open a new terminal.

**Option C: pip, into the current environment** (a virtualenv, or a conda or Databricks environment):

```bash
python3 -m pip install git+https://github.com/Javid-98/python-pyspark-optimizer.git@v0.3.0
```

On Windows, use `py -m pip ...`. On a Databricks cluster, run `%pip install git+https://github.com/Javid-98/python-pyspark-optimizer.git@v0.3.0` in a notebook
cell. You can also `pip install` the `.whl` file from the release.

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

If you installed with pip and the `sparkcheck` command isn't found, use `python3 -m sparkcheck ...`
(Windows: `py -m sparkcheck ...`). Colors are turned off automatically when output isn't a terminal, or when
`NO_COLOR` is set. Exit code 1 means there are findings at or above `--fail-on` (default `warning`), which is
useful in CI.

### 2. Browser extension (Chrome and Firefox)

The extension isn't in the Chrome Web Store or Firefox Add-ons yet, so you load it yourself. It takes about a
minute.

**Chrome, Edge or Brave:**
1. Download `sparkcheck-chrome-<version>.zip` from the [latest release](https://github.com/Javid-98/python-pyspark-optimizer/releases/latest) and **unzip it**
   into a folder you'll keep, such as `Documents/sparkcheck-chrome`. Chrome loads the folder, not the zip.
2. Open `chrome://extensions` (Edge: `edge://extensions`, Brave: `brave://extensions`).
3. Turn on **Developer mode**, in the top-right corner.
4. Click **Load unpacked** and choose the unzipped folder (the one that contains `manifest.json`).
5. Pin sparkcheck from the puzzle-piece menu so the icon stays visible.

Chrome keeps the extension across restarts. To update, unzip the new version over the same folder and click
the ↻ button on the extension's card.

**Firefox (128 or newer):**
1. Download `sparkcheck-firefox-<version>.zip` from the [latest release](https://github.com/Javid-98/python-pyspark-optimizer/releases/latest). You don't need to unzip it.
2. Open `about:debugging#/runtime/this-firefox`.
3. Click **Load Temporary Add-on…** and choose the zip file.

Firefox removes temporary add-ons when it restarts. For a permanent install, the zip has to be signed by
Mozilla: upload it as an unlisted add-on at addons.mozilla.org. It's free and usually automatic.

**Use it:** open a notebook, then click the sparkcheck icon. The popup lists suggestions by cell. Click a cell
or a line number to jump there. Expand a suggestion to see the reason and the code, then click **Copy**. Tick
"Also show complexity hints" for Python complexity findings.

It reads the code cells from the notebook editor on the page, skipping markdown, `%sql` and `%scala` cells. It
analyzes them together, so a DataFrame defined in cell 1 is tracked in cell 5. The browser integration is
currently tested and working with Jupyter (Notebook and JupyterLab), Databricks and Google Colab.

### 3. VS Code extension

1. Download `sparkcheck-<version>.vsix` from the [latest release](https://github.com/Javid-98/python-pyspark-optimizer/releases/latest).
2. In VS Code, open the Extensions view, then the `…` menu at its top, choose **Install from VSIX…** and pick
   the file. From a terminal you can instead run `code --install-extension sparkcheck-0.3.0.vsix`.
3. Open a `.py` file or notebook that uses PySpark.

Findings appear as underlines in `.py` files and notebooks. Hover one for the suggestion, or use the light bulb
(Ctrl+. / Cmd+.) to **copy** the suggested code. The extension runs with your Python 3.10+: the interpreter
selected in the Python extension, then `python3` (or `py -3` on Windows). It needs no pip install, since
sparkcheck is bundled. Set `sparkcheck.pythonPath` to choose another interpreter. See
[extensions/vscode/README.md](extensions/vscode/README.md) for all settings.

### 4. pre-commit / CI

```yaml
# .pre-commit-config.yaml
repos:
  - repo: https://github.com/Javid-98/python-pyspark-optimizer
    rev: v0.3.0
    hooks:
      - id: sparkcheck
```

In GitHub Actions or any other CI, run `pip install git+https://github.com/Javid-98/python-pyspark-optimizer.git@v0.3.0` and then `sparkcheck check . --fail-on warning`.

### Updating to a new release

Nothing updates on its own: sparkcheck has no update check and makes no network calls. When a new version
appears on the [releases page](https://github.com/Javid-98/python-pyspark-optimizer/releases), install it again:

| Tool | How to update | Check the version |
|---|---|---|
| CLI binary | download the new file from the latest release and replace the old one (same name, same place); on macOS run the `xattr` step again | `sparkcheck --version` |
| pipx | `pipx install --force git+https://github.com/Javid-98/python-pyspark-optimizer.git@v0.3.0` | `sparkcheck --version` |
| pip | `python3 -m pip install --upgrade git+https://github.com/Javid-98/python-pyspark-optimizer.git@v0.3.0`, or the new `.whl` | `sparkcheck --version` |
| Chrome / Edge / Brave | unzip the new zip **over the same folder**, then click ↻ on the extension's card in `chrome://extensions` | the version on that card |
| Firefox | remove the old temporary add-on and load the new zip (temporary add-ons are removed on restart anyway) | `about:debugging` |
| VS Code | **Install from VSIX…** with the new `.vsix`; it replaces the old version, then reload the window | Extensions view → sparkcheck |
| pre-commit | `pre-commit autoupdate`, or change `rev:` to the new tag | `.pre-commit-config.yaml` |

Each release lists what changed. New rules can show new suggestions on code that had none before; use
`--ignore` or `# sparkcheck: ignore[CODE]` (see [Controls](#controls)) for any you don't want.

### Troubleshooting

| Problem | Fix |
|---|---|
| `sparkcheck: command not found` | Standalone program: move it to a folder on your PATH, or run it with its full path. pip install: use `python3 -m sparkcheck`, or run `pipx ensurepath` and open a new terminal |
| macOS: "cannot be opened because the developer cannot be verified" | `xattr -d com.apple.quarantine sparkcheck`, or **Open Anyway** in System Settings → Privacy & Security |
| Windows: "Windows protected your PC" | Click **More info**, then **Run anyway** (the program isn't code-signed yet) |
| Chrome: "Manifest file is missing or unreadable" | Unzip first, then choose the folder that contains `manifest.json` |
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

**Techniques from *High Performance Spark*, 2nd ed. (SPK021–SPK026)**: the book's main advice for joins,
partition-level work and aggregations, turned into checks. Before/after examples:
[examples/high_performance_spark.py](examples/high_performance_spark.py).

| Code | Detects | Suggestion |
|---|---|---|
| SPK021 | join condition with no equality (only ranges, a UDF or `contains`): nested-loop / cartesian join | join on an equal key (or a bucket like the date) and keep your condition as an extra filter |
| SPK022 | `a.join(b, "k").groupBy("k").agg(...)` | aggregate first, then join one row per key: `a.groupBy("k").agg(...).join(b, "k")` |
| SPK023 | `mapPartitions` / `mapInPandas` function that turns the partition into a list (`list(it)`, `sorted(it)`, list comprehension, append loop) | a generator: process one record or batch at a time and `yield` |
| SPK024 | connection, client, HTTP request or model loaded inside a UDF, `rdd.map` or `foreach` | set it up once per partition (`mapPartitions` / `foreachPartition`) or once per task with an `Iterator[pd.Series]` pandas UDF |
| SPK025 | `reduceByKey` / `aggregateByKey` / `combineByKey` / `foldByKey` that append to a list (groupByKey in disguise) | a fixed-size value per key (count, sum, max, top N) |
| SPK026 | `spark.sql(f"...")`, `.format()`, `%` or `+` building the query | parameter markers `:name` with `args={...}`; table names via `IDENTIFIER(:name)` |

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

## Measure the impact on your own data

A suggestion is only useful if it helps **your** job. In the browser extension, expand a suggestion and click
**Measure on my data**. This copies a cell; paste it into your notebook and run it. The first time, also run
the `%pip install` line shown under the button. A result card appears below the cell:

```text
sparkcheck SPK013 (cell 2, line 1): Confirmed
  2.5 times faster with the same results.
                                    original           suggested
  Time (median)                       4.08 s              1.66 s  -59%
  Shuffle                           485.7 MB                 0 B  -100%
  [ok] Same result: 9,554,778 rows, 19 columns
```

(NYC yellow taxi trips, January to March 2024, on a laptop.)

It works for any rule. The cell holds your own code twice, as it is and with the suggestion applied:
- **Ready to run** when sparkcheck can write the whole change.
- **Parts marked `FILL IN`** when only you know something, such as the join key. Nothing runs until you replace them.
- **No button, with the reason shown**, when there is nothing to time: readability hints (CPX rules) and settings
  that are fixed when Spark starts.

**What it checks**
- **Same answer**: for DataFrames, columns, types and every row, in any order. RDDs, pandas data, lists and plain
  values are compared too. Decimals may differ by rounding. Anything that can't be compared is listed on the card.
- **Join keys** (SPK022): duplicates, nulls and skew. Duplicates on the joined side can make the rewrite wrong.
- **Speed**: 3 timed runs of each version in alternating order, after an untimed run of both. Shuffle, disk spill,
  data read, memory and data sent to the driver come from Spark. Databricks serverless and Spark Connect hide
  those, so only time is shown.

| Verdict | Meaning | In the false positive rate? |
|---|---|---|
| Confirmed | Same results, and clearly faster, or much less shuffle or memory. Also when the original runs out of memory and the suggestion doesn't. | Yes |
| No real gain, Slower | Same results, but it doesn't help here | Yes, as a false positive |
| Results differ, Suggestion failed | Don't apply it as it is | Yes, as a false positive |
| Safe to apply | Same results; it protects against running out of memory or unsafe SQL, which timing can't show | No |
| Changes the result | Different on purpose, such as `collect()` limited to 1,000 rows. Results are not compared. | No |
| Inconclusive | Too fast, too noisy, no rows, random results, or the original fails | No |

The **false positive rate** is the share of measured suggestions that were not confirmed. It covers this notebook
session only and restarts with it; `sparkcheck.measure_summary()` prints it. It can't show problems sparkcheck *missed*.

**Good to know**
- Each version runs 4 times, which costs compute. Cells start with `sample=0.1` (10% of the main DataFrame) when
  possible; set `sample=None` for all of it. A sample can understate the gain.
- `df.write...` is replaced by a dry run that computes everything and stores nothing. Other code that changes data
  (`foreach`, `INSERT`, `to_csv`...) gets a `FILL IN` marker. sparkcheck can't see inside functions you import, so
  read the cell before running it.
- Measuring runs inside your own Spark session. Its caches and settings are cleaned up after each run, and nothing
  is saved or sent anywhere.

You can also compare any two versions yourself:

```python
import sparkcheck
sparkcheck.measure(lambda: slow_version(), lambda: fast_version())
```

## Controls

- `# sparkcheck: ignore` or `# sparkcheck: ignore[SPK001,PERF003]` at the end of a line silences findings on that line.
- `--select SPK,PERF001` / `--ignore CPX005` filter by code or prefix.
- `--format json` produces machine-readable output for editors and CI.
- `--fail-on {info,warning,error,never}` sets the exit code for CI. The default fails on warnings.
- `--no-fixes` hides the advice and suggested code.

## Privacy: everything runs locally

sparkcheck gives **suggestions only**. It never edits your files or notebooks.

- **CLI**: no network code at all. Python standard library only.
- **Measuring** ([above](#measure-the-impact-on-your-own-data)) is the only part that runs your code. It happens in
  your own notebook session, and only when you run the cell.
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
git clone https://github.com/Javid-98/python-pyspark-optimizer.git
cd python-pyspark-optimizer
python -m pip install -e ".[dev]"
python -m pytest                                   # analyzer, CLI, API (Spark tests skip without pyspark)
node --test extensions/vscode/test/extension.test.js

python scripts/fetch_pyodide.py                    # once: Pyodide runtime (13 MB), checked against SHA256SUMS
python scripts/build.py all                        # dist/browser/{chrome,firefox} + zips, dist/vscode/*.vsix
```

To try a local change in the browser, load `dist/browser/chrome` with **Load unpacked**, or
`dist/browser/firefox/manifest.json` with **Load Temporary Add-on**.

CI (`.github/workflows/ci.yml`) runs the tests on Windows, macOS and Linux with Python 3.10–3.14, plus the
Spark equivalence tests on a real Spark. Tagging `v*` runs `release.yml`, which builds the wheel,
standalone binaries for each OS (PyInstaller), the browser zips and the `.vsix`.

Layout: `spark_rules.py` (SPK), `complexity.py` (metrics, PERF, CPX), `hotspots.py`, `analyzer.py` (glue,
suppressions, notebook line mapping), `report.py`, `cli.py`, `api.py` (JSON interface used by the extensions).
