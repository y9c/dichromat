"""Publish only the self-contained sample reports and aggregate statistics."""

import os
import shutil
import sys
from pathlib import Path

source, site = map(Path, sys.argv[1:])
site.mkdir(exist_ok=True)
sif, data = os.environ["SIF_TAG"], os.environ["DATA_TAG"]
repo = "https://github.com/y9c/litmus"
shutil.copyfile(source / "performance.svg", site / "performance.svg")
shutil.copyfile(source / "mixed/lengths.tsv", site / "accuracy.tsv")
links = []
for key, label in [
    ("hp", "DNA 4mC-AMD-seq · SE"),
    ("dna", "DNA 5mC-UBS-seq · PE"),
    ("ubs", "RNA m5C-UBS-seq · SE"),
    ("etam", "m6A-eTAM-seq · PE"),
    ("cam", "m6A-CAM-seq · PE"),
    ("mixed", "Simulation · PE"),
]:
    if key == "dna" and not (source / key).is_dir():
        continue
    html = (source / key / "report.html").read_text()
    if "LITMUS" not in html or len(html) < 1000:
        raise ValueError(key)
    (site / f"{key}.html").write_text(html)
    links.append(f'<a href="{key}.html">{label} ↗</a>')
(site / "index.html").write_text(f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>LITMUS | Benchmark reports</title>
<style>
body{{margin:4vw auto;color:#17354a;font:16px/1.55 system-ui;max-width:1430px;padding:0 4vw}}
header,nav,footer{{display:flex;gap:1em;flex-wrap:wrap;align-items:center}}
header{{justify-content:space-between;border-bottom:1px solid #d6e4ea;padding-bottom:1em}}
h1{{font-size:clamp(24px,3vw,42px);margin:0}}a{{color:#006962;text-underline-offset:4px}}
nav a{{background:#e5f5f2;padding:10px 16px;border-radius:8px;font-weight:600;text-decoration:none}}
nav a:hover{{background:#cdeae6}}figure{{margin:2em 0;overflow:auto}}img{{width:100%;min-width:980px}}
footer{{border-top:1px solid #d6e4ea;padding-top:1em}}p{{color:#536b7c}}
</style><header><h1>LITMUS · Benchmark reports</h1><a href="{repo}">GitHub ↗</a></header>
<p>Open a report to explore read quality, mapping, duplication and site counts.</p>
<nav>{"".join(links)}</nav>
<figure><img src="performance.svg" alt="Mapping yield by trimmed length, time and memory"></figure>
<p>Only simulated pairs have known source coordinates. The DNA 4mC library is a workflow control.</p>
<footer><a href="{repo}/releases/tag/{sif}">LITMUS {sif}</a>
<a href="{repo}/releases/download/{data}/litmus-{data}.tar.xz">Download {data}</a>
<a href="accuracy.tsv">Simulation accuracy · TSV</a><a href="performance.svg">Figure · SVG</a></footer></html>""")
