#!/usr/bin/env python3
"""Run the book's lab notebooks against Qdrant in real Jupyter kernels (nbclient).

Replaces verify_all_labs.py, whose exec()-per-cell harness could not run IPython syntax
(mid-cell %magics, `x = ! cmd`), shared one globals dict across every notebook, and kept
no per-cell errors. Here each notebook gets its own kernel, exactly as in JupyterLab
(the image's kernel config cds to /home/jovyan, so paths resolve as they do for a reader).

Run inside the aips-notebooks container:
  python /tmp/notebooks/engines/qdrant/run_labs_nbclient.py                 # all chapter labs
  python /tmp/notebooks/engines/qdrant/run_labs_nbclient.py chapters/ch07   # one chapter
Writes lab_run_report.json + FULL_BOOK_LAB_REPORT.md, and every executed notebook under
lab-runs/ (its outputs are the Qdrant evidence the aips-validate skill cites).
"""
import json
import os
import sys
import time
from pathlib import Path

import nbformat
from nbclient import NotebookClient
from nbclient.exceptions import CellTimeoutError, DeadKernelError

ROOT = Path("/tmp/notebooks")
HERE = ROOT / "engines" / "qdrant"
OUT = HERE / "lab-runs"
KERNEL_HOME = "/home/jovyan"
CELL_TIMEOUT = 1800  # ponytail: fixed 30 min per cell; long fine-tuning cells report TIMEOUT, raise if a chapter needs it
SKIP = {"chapters/ch11/a.defunct.synthesize-search-sessions.ipynb",  # upstream marks it defunct
        "chapters/aips-test-suite.ipynb"}  # engine test suite, not a book lab; runs past the cell timeout


def run(path: Path) -> dict:
    rel = str(path.relative_to(ROOT))
    nb = nbformat.read(path, as_version=4)
    t0 = time.time()
    status = "ok"
    try:
        NotebookClient(nb, timeout=CELL_TIMEOUT, kernel_name="python3", allow_errors=True).execute()
    except CellTimeoutError:
        status = "timeout"  # cells after the timed-out one did not run
    except DeadKernelError:
        status = "kernel-died"  # usually OOM; check `docker stats`
    errors = []
    code = [c for c in nb.cells if c.cell_type == "code"]
    for i, c in enumerate(code):
        for o in c.get("outputs", []):
            if o.get("output_type") == "error":
                errors.append({"cell": i, "ename": o["ename"], "evalue": o["evalue"][:300],
                               "source": c.source[:200]})
    ran = sum(1 for c in code if c.get("execution_count"))
    if status == "ok" and errors:
        status = "error"
    dest = OUT / rel
    dest.parent.mkdir(parents=True, exist_ok=True)
    nbformat.write(nb, dest)
    return {"path": rel, "status": status, "cells": len(code), "ran": ran,
            "errors": errors, "seconds": round(time.time() - t0, 1)}


def report_md(results: list) -> str:
    by = lambda s: [r for r in results if r["status"] == s]
    lines = ["# Full book lab verification (Qdrant, nbclient)", "",
             "Each notebook ran in its own Jupyter kernel with the engine set to Qdrant "
             "(`engines/qdrant/run_labs_nbclient.py`). Executed copies are in `lab-runs/`.", "",
             f"- Notebooks: **{len(results)}**"]
    for s in ("ok", "error", "timeout", "kernel-died", "invalid-engine-switched"):
        lines.append(f"- {s}: **{len(by(s))}**")
    for s in ("invalid-engine-switched", "error", "timeout", "kernel-died", "ok"):
        if not by(s):
            continue
        lines += ["", f"## {s}"]
        for r in by(s):
            lines.append(f"- `{r['path']}` ran {r['ran']}/{r['cells']} cells, {r['seconds']}s")
            if r["errors"]:
                e = r["errors"][0]  # the first error; later ones are often its cascade
                lines.append(f"  - first error, cell {e['cell']}: `{e['ename']}: {e['evalue'][:160]}`")
                if len(r["errors"]) > 1:
                    lines.append(f"  - +{len(r['errors']) - 1} more")
    return "\n".join(lines) + "\n"


def main():
    # Kernels start in /home/jovyan (ipython_kernel_config.py) and import the image's copy of aips
    # from there, so the engine must be set in THAT copy's data/system.config, not /tmp/notebooks'.
    os.chdir(KERNEL_HOME)
    sys.path.insert(0, KERNEL_HOME)
    import aips
    aips.set_engine("qdrant")  # persisted to data/system.config, read by every kernel
    print("engine:", type(aips.get_engine()).__name__, "| aips from", aips.__file__, flush=True)
    if not aips.get_engine().health_check(log=True):
        sys.exit("Qdrant is not healthy; start it with: docker compose up -d qdrant")
    scope = sys.argv[1] if len(sys.argv) > 1 else "chapters"
    paths = [p for p in sorted((ROOT / scope).rglob("*.ipynb"))
             if str(p.relative_to(ROOT)) not in SKIP and ".ipynb_checkpoints" not in str(p)]
    results = []
    for p in paths:
        print(f"== {p.relative_to(ROOT)}", flush=True)
        aips.set_engine("qdrant")  # aips silently falls back to another engine when Qdrant is unhealthy
        r = run(p)
        # if Qdrant went down mid-notebook, aips rewrote the config: that result is not a Qdrant result
        r["engine_after"] = aips.environment.get("AIPS_SEARCH_ENGINE")
        if str(r["engine_after"]).lower() != "qdrant":
            r["status"] = "invalid-engine-switched"
        print(f"   {r['status']} ran {r['ran']}/{r['cells']} errors={len(r['errors'])} {r['seconds']}s", flush=True)
        results.append(r)
        # rewrite after every notebook so a crash mid-run keeps what finished
        (HERE / "lab_run_report.json").write_text(json.dumps(results, indent=2))
        (HERE / "FULL_BOOK_LAB_REPORT.md").write_text(report_md(results))
    bad = sum(r["status"] != "ok" for r in results)
    print(f"done: {len(results) - bad} ok, {bad} not ok")


if __name__ == "__main__":
    main()
