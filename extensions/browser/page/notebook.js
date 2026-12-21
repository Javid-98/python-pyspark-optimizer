/*
 * Injected into the notebook tab only when you click the sparkcheck button (activeTab permission).
 * It reads the text of code cells and can scroll to a cell. It sends nothing anywhere: the popup
 * receives the cells and analyzes them locally.
 *
 * Supported editors, found in this order:
 *   Monaco        - Databricks (new editor), Google Colab, Microsoft Fabric / Azure Synapse
 *   CodeMirror 6  - JupyterLab 4, Jupyter Notebook 7, Kaggle, SageMaker Studio, Deepnote
 *   CodeMirror 5  - classic Jupyter Notebook, JupyterLab 3, older Databricks
 *   Ace           - Apache Zeppelin
 */
(() => {
  if (window.__sparkcheckPage) return;

  // Cells that hold prose or raw text, not code.
  const NON_CODE = [
    ".jp-MarkdownCell", ".jp-RawCell",           // JupyterLab / Notebook 7
    ".text_cell", ".rendered_html",               // classic Notebook
    ".text-cell", "colab-text-cell",              // Colab
  ].join(",");
  // Containers of editors that are not notebook cells (consoles, file editors, search boxes...).
  const NOT_A_CELL = [".jp-CodeConsole", ".jp-FileEditor", ".monaco-inputbox", ".find-widget",
                      ".lm-mod-hidden"].join(",");

  function visible(el) {
    return el.isConnected && !el.closest(NOT_A_CELL) && !el.closest(NON_CODE) && el.getClientRects().length > 0;
  }

  function monacoDomText(node) {
    const lines = [...node.querySelectorAll(".view-line")];
    lines.sort((a, b) => parseFloat(a.style.top || 0) - parseFloat(b.style.top || 0));
    return lines.map((l) => l.textContent.replace(/\u00a0/g, " ")).join("\n");
  }

  function kaggleEditors() {
    // Kaggle virtualizes its notebook DOM, so DOM-only discovery misses cells that
    // are currently offscreen. Its JupyterLab app exposes the complete cell models.
    const widgets = window.jupyterapp?.shell?.currentWidget?.content?.widgets;
    if (!Array.isArray(widgets) || !widgets.length) return null;
    const cells = [];
    for (const widget of widgets) {
      const model = widget?.model;
      const getSource = model?.sharedModel?.getSource;
      if (model?.type !== "code" || typeof getSource !== "function") continue;
      const node = widget.node;
      if (!node) continue;
      cells.push({ el: node, kind: "codemirror6", text: () => getSource.call(model.sharedModel) });
    }
    return cells.length ? cells : null;
  }

  function editors() {
    const kaggle = /kaggle\.com$/.test(location.hostname) ? kaggleEditors() : null;
    if (kaggle) return kaggle;
    const found = [];
    const add = (el, kind, text) => {
      if (!el || !visible(el) || found.some((f) => f.el === el || f.el.contains(el) || el.contains(f.el))) return;
      found.push({ el, kind, text });
    };

    const monaco = window.monaco && window.monaco.editor;
    if (monaco && typeof monaco.getEditors === "function") {
      for (const ed of monaco.getEditors()) {
        const node = ed.getContainerDomNode && ed.getContainerDomNode();
        const model = ed.getModel && ed.getModel();
        if (node && model) add(node, "monaco", () => model.getValue());
      }
    }
    document.querySelectorAll(".monaco-editor").forEach((node) => add(node, "monaco-dom", () => monacoDomText(node)));

    document.querySelectorAll(".cm-editor").forEach((node) => {
      const content = node.querySelector(".cm-content");
      const view = content && content.cmView && content.cmView.view;
      add(node, "codemirror6", () =>
        view ? view.state.doc.toString() : [...node.querySelectorAll(".cm-line")].map((l) => l.textContent).join("\n"));
    });

    document.querySelectorAll(".CodeMirror").forEach((node) => {
      if (node.CodeMirror) add(node, "codemirror5", () => node.CodeMirror.getValue());
    });

    document.querySelectorAll(".ace_editor").forEach((node) => {
      const ed = node.env && node.env.editor;
      add(node, "ace", () => (ed ? ed.getValue() : (node.querySelector(".ace_content") || node).innerText));
    });

    found.sort((a, b) => (a.el.compareDocumentPosition(b.el) & Node.DOCUMENT_POSITION_FOLLOWING ? -1 : 1));
    return found;
  }

  function site() {
    const h = location.hostname;
    if (/databricks/.test(h)) return "Databricks";
    if (h === "colab.research.google.com") return "Google Colab";
    if (/kaggle\.com$/.test(h)) return "Kaggle";
    if (/fabric\.microsoft\.com$|azuresynapse\.net$/.test(h)) return "Microsoft Fabric / Synapse";
    if (/sagemaker/.test(h)) return "SageMaker";
    if (document.querySelector(".jp-Notebook")) return "JupyterLab / Notebook 7";
    if (document.querySelector("#notebook-container")) return "Jupyter Notebook";
    if (document.querySelector(".paragraph") && document.querySelector(".ace_editor")) return "Zeppelin";
    return h || "this page";
  }

  // The element showing `line` (1-based) of an editor, when the editor has rendered it.
  function lineElement(target, line) {
    try {
      if (target.kind === "codemirror6") {
        const view = target.el.querySelector(".cm-content").cmView.view;
        const pos = view.state.doc.line(Math.min(line, view.state.doc.lines)).from;
        const { node } = view.domAtPos(pos);
        const elNode = node.nodeType === 1 ? node : node.parentElement;
        return elNode.closest(".cm-line") || null;
      }
      if (target.kind === "codemirror5") {
        const cm = target.el.CodeMirror;
        cm.scrollIntoView({ line: line - 1, ch: 0 });
        return target.el.querySelectorAll(".CodeMirror-code > div")[line - 1 - cm.getViewport().from] || null;
      }
      if (target.kind === "ace") {
        target.el.env.editor.scrollToLine(line - 1, true, false);
        return null;
      }
      if (target.kind === "monaco") {
        const ed = window.monaco.editor.getEditors().find((e) => e.getContainerDomNode() === target.el);
        if (ed) ed.revealLineInCenter(line);
        return null;
      }
    } catch (e) {
      return null;
    }
    return null;
  }

  function flash(node, outline) {
    const prev = [node.style.outline, node.style.outlineOffset];
    node.style.outline = outline;
    node.style.outlineOffset = "2px";
    setTimeout(() => { [node.style.outline, node.style.outlineOffset] = prev; }, 1800);
  }

  let last = [];
  window.__sparkcheckPage = {
    cells() {
      last = editors();
      const cells = last.map((e) => {
        try { return e.text(); } catch (err) { return ""; }
      });
      return { site: site(), cells, kinds: [...new Set(last.map((e) => e.kind))] };
    },
    reveal(index, line) {
      const target = (last.length ? last : editors())[index - 1];
      if (!target) return false;
      const spot = (line && lineElement(target, line)) || target.el;
      const tall = spot === target.el && target.el.getBoundingClientRect().height > innerHeight * 0.8;
      spot.scrollIntoView({ block: tall ? "start" : "center", behavior: "smooth" });
      flash(target.el, "2px solid #f59e0b");
      if (spot !== target.el) flash(spot, "2px solid #f59e0b");
      return true;
    },
  };
})();
