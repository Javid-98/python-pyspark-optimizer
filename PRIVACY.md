# Privacy policy

*Applies to the sparkcheck command-line tool, the sparkcheck browser extension (Chrome, Edge, Brave, Firefox)
and the sparkcheck VS Code extension. Last updated: 21 December 2026.*

**sparkcheck collects no data.** It has no servers, no accounts, no analytics, no telemetry and no crash
reporting.

## What the browser extension does

- When you click the sparkcheck icon, it reads the code cells of the notebook open in the current tab. It
  does this only on your click, only in that tab (the `activeTab` and `scripting` permissions).
- It analyzes the code inside the extension with a copy of Python (Pyodide) that ships in the extension
  package. Nothing is downloaded at run time.
- The results are shown in the popup and then discarded. The code is not stored, logged or sent anywhere.
- The extension's content security policy (`connect-src 'self'`) blocks every network request to anything
  outside the extension itself, so it can't send your code anywhere even by mistake.
- The only thing it saves is your "Also show complexity hints" choice, in the extension's local storage.

## What the VS Code extension and CLI do

- They run the analysis with a Python interpreter on your own computer, on files you open or name.
- They make no network requests.
- They never change your files: they only show suggestions.

## Third parties

None. sparkcheck shares nothing with anyone, because it collects nothing.

## Changes and contact

Changes to this policy are published in this file in the
[sparkcheck repository](https://github.com/Javid-98/python-pyspark-optimizer/blob/main/PRIVACY.md). Questions:
open an issue at https://github.com/Javid-98/python-pyspark-optimizer/issues.
