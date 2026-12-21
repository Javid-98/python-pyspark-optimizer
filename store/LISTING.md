# Store listing text

Copy and paste these into each store's form. Images are in [assets/](assets/); regenerate them with
`python scripts/build.py browser && python scripts/make_store_assets.py`.

Privacy policy URL (all stores): https://github.com/Javid-98/python-pyspark-optimizer/blob/main/PRIVACY.md
Homepage / support URL: https://github.com/Javid-98/python-pyspark-optimizer

---

## Name

sparkcheck – PySpark suggestions for notebooks

## Short description (132 characters max)

Finds slow and out-of-memory PySpark patterns in Jupyter, Databricks and Colab notebooks and suggests faster code. Runs locally.

## Long description

sparkcheck reads the PySpark code in the notebook you have open and suggests faster, safer versions, built
from your own variable and column names.

It finds:
• slow patterns: row-at-a-time Python UDFs, count() used to test for emptiness, withColumn in loops
• out-of-memory risks: collect() and toPandas() on big data, unbounded collect_list, broadcasting collected
  data, DataFrames grown in loops, risky memory settings
• best practices from "High Performance Spark": joins without an equality key, aggregating after a join
  instead of before, per-record database connections and model loading, SQL built with f-strings
• optional Python complexity hints

How to use it: open a notebook and click the sparkcheck icon. Suggestions are listed by cell; click one to
jump to the line, expand it to see why and the suggested code, and copy it with one click.

Works in Jupyter Notebook, JupyterLab, Databricks, Google Colab, Kaggle, Microsoft Fabric / Azure Synapse
and Zeppelin.

Private by design:
• Runs entirely inside your browser with a bundled copy of Python (Pyodide). Your code never leaves the page.
• No account, no servers, no analytics. The extension blocks all outside network requests.
• Only reads the page when you click the icon. Never changes your notebook.

Open source (MIT). Also available as a command-line tool and a VS Code extension:
https://github.com/Javid-98/python-pyspark-optimizer

## Category

Chrome: Developer Tools · Firefox: Other (or "Developer Tools" if offered) · Edge: Developer tools

## Language

English

---

## Chrome Web Store: Privacy practices tab

**Single purpose:**
Analyze the PySpark code in the notebook on the current tab and show performance suggestions.

**Permission justifications:**
- `activeTab`: lets the extension read the notebook on the tab the user is looking at, only after the user
  clicks the extension icon. No access to other tabs or sites.
- `scripting`: injects a small script into that tab, after the click, to read the text of the notebook's
  code cells and to scroll to a cell when the user clicks a suggestion.

**Remote code:** No, I am not using remote code. All JavaScript and WebAssembly (Pyodide) ships inside the
package; the content security policy allows only the extension's own files (`connect-src 'self'`).

**Data usage:** tick nothing. The extension does not collect or transmit any user data.
Then tick all three certifications (not sold, not used for unrelated purposes, not used for credit).

**Why the CSP contains `'wasm-unsafe-eval'`** (reviewers sometimes ask): it is the Manifest V3 keyword that
allows compiling WebAssembly. The extension runs Python compiled to WebAssembly (Pyodide, bundled). It does
not allow JavaScript `eval`.

## Firefox Add-ons: notes to reviewer

sparkcheck analyzes PySpark code in the notebook on the active tab when the user clicks the toolbar button.
It runs Python in the browser with Pyodide 0.27.5. The files in `pyodide/` are unmodified copies of the official
Pyodide 0.27.5 distribution, from https://cdn.jsdelivr.net/pyodide/v0.27.5/full/ (fetched and checked by
`scripts/fetch_pyodide.py`); their SHA-256 hashes are in `vendor/pyodide/SHA256SUMS` in the source repository. The Python files in `py/` are
the plain, unminified sparkcheck sources from `src/sparkcheck/`. No build step changes the JavaScript:
`scripts/build.py` in the repository only copies files and writes the manifest.
Source: https://github.com/Javid-98/python-pyspark-optimizer (tag matching the version).

Data collection: none (`data_collection_permissions: none` in the manifest).

## Images

| File | Use |
|---|---|
| `assets/screenshot-1-suggestions.png` (1280×800) | Chrome, Edge, Firefox screenshots |
| `assets/screenshot-2-sql.png` (1280×800) | 〃 |
| `assets/screenshot-3-joins.png` (1280×800) | 〃 |
| `assets/promo-small-440x280.png` | Chrome "small promo tile" (required) |
| `assets/promo-marquee-1400x560.png` | Chrome "marquee promo tile" (optional) |
| `extensions/browser/icons/icon-128.png` | store icon (128×128) |
