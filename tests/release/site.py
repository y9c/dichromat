"""Publish self-contained sample reports and aggregate statistics only."""

import csv
import os
import shutil
import sys
from html import escape
from pathlib import Path

source, site = map(Path, sys.argv[1:])
site.mkdir(exist_ok=True)
sif, data = map(escape, (os.environ["SIF_TAG"], os.environ["DATA_TAG"]))
repo = "https://github.com/y9c/litmus"
shutil.copyfile(source / "performance.svg", site / "performance.svg")
shutil.copyfile(source / "mixed/lengths.tsv", site / "accuracy.tsv")
libraries = {
    "hp": "DNA 4mC-AMD-seq · SE",
    "dna": "DNA 5mC-UBS-seq · PE",
    "ubs": "RNA m5C-UBS-seq · SE",
    "etam": "RNA m6A-eTAM-seq · PE",
    "cam": "RNA m6A-CAM-seq · PE",
    "mixed": "Simulation · PE",
}


def length_panel(key):
    with (source / key / "yield.tsv").open() as f:
        rows = [list(map(int, row)) for row in list(csv.reader(f, delimiter="\t"))[1:]]
    bins = {}
    for nt, clean, mapped, target, kept in rows:
        if not 0 <= kept <= target <= mapped <= clean:
            raise ValueError(f"Inconsistent counts at {nt}")
        b = bins.setdefault(nt // 10, [0] * 4)
        for i, n in enumerate([clean, mapped, target, kept]):
            b[i] += n
    peak = max((b[0] for b in bins.values()), default=0) or 1
    lines = []
    for q, (n, m, t, k) in sorted(bins.items()):
        if not n:
            continue
        # All three fractions use the same denominator, including unassigned reads.
        cells = "".join(
            f'<td><div class="track"><b style="width:{v / n:.3%}"></b></div>{v / n:.1%}</td>'
            for v in (m, t, k)
        )
        lines.append(
            f'<tr><th>{10 * q}–{10 * q + 9}</th><td><div class="track"><b style="width:{n / peak:.3%}"></b></div>{n:,}</td>{cells}</tr>'
        )
    accuracy = ""
    if key == "mixed":
        with (site / "accuracy.tsv").open() as f:
            truth = list(csv.DictReader(f, delimiter="\t"))
        calls = []
        for r in truth:
            n, a, c = map(int, (r["total"], r["called"], r["correct"]))
            if not 0 <= c <= a <= n or not n:
                raise ValueError("Invalid paired truth counts")
            parts = "".join(
                f'<i style="width:{v / n:.5%}"></i>' for v in (c, a - c, n - a)
            )
            prec = f"{c / a:.2%}" if a else "—"
            calls.append(
                f'<tr><th>{int(r["nt"])} nt</th><td><div class="split">{parts}</div></td><td>{c:,}</td><td>{a - c:,}</td><td>{n - a:,}</td><td>{prec}</td><td>{c / n:.2%}</td></tr>'
            )
        accuracy = f"""<h2>Known origins · both mates</h2><p>Correct pairs match the reference and strand, with both boundaries within 2 nt for each mate. Precision uses called pairs. Recall uses every input pair.</p>
        <div class="scroll"><table><thead><tr><th>Original</th><th>Input pairs</th><th>Correct</th><th>Other calls</th><th>No call</th><th>Precision</th><th>Recall</th></tr></thead><tbody>{"".join(calls)}</tbody></table></div>
        <a href="accuracy.tsv">Download simulation counts ↓</a>"""
    return f"""<div id="length" class="panel" hidden>{accuracy}
    <h2>Yield by trimmed R1 length</h2>
    <p>Each percentage uses all clean R1 or single reads in that bin. Mapped includes mask layers. Target includes transcript and genome hits. Retained counts target reads after deduplication. Input bars scale to the largest bin.</p>
    <div class="scroll"><table><thead><tr><th>Length (nt)</th><th>Clean</th><th>Mapped</th><th>Target</th><th>Retained</th></tr></thead><tbody>{"".join(lines)}</tbody></table></div>
    <a href="{key}.tsv">Download counts by nucleotide ↓</a></div>"""


styles = """#length .scroll{overflow:auto}#length table{min-width:700px}
#length tbody th{position:static;text-align:left}#length td{font:13px system-ui;font-variant-numeric:tabular-nums}
#length .track{display:inline-block;width:55%;background:#e6edef;height:8px;margin-right:10px;text-align:left}
#length b{display:block;height:100%;background:#097e75}#length td:nth-child(2) b{background:#7b96aa}
#length td:nth-child(3) b{background:#566eae}#length td:nth-child(5) b{background:#805b99}
#length .split{display:flex;height:12px;min-width:160px}#length i{background:#097e75}
#length i+i{background:#c56a32}#length i+i+i{background:#becdd6}
#length thead th:nth-child(3){color:#00796e}#length .scroll:first-of-type table:has(.split) thead th:nth-child(4){color:#b55824}
#length p{font-size:13px;color:#425f74;max-width:100ch}
.series{display:flex;align-items:center;flex-wrap:wrap;gap:8px 22px;padding:8px 3%;background:#eff6f6;font-size:13px}
.series strong{margin-right:auto}.series a{text-decoration:underline}
@media print{.series{display:none}#length .scroll{overflow:visible}#length table{min-width:0}}"""

links = []
for key, label in libraries.items():
    sample = source / key
    html = (sample / "report.html").read_text()
    if (
        "LITMUS" not in html
        or len(html) < 1000
        or '<div class="panel" id="summary">' not in html
    ):
        raise ValueError(key)
    shutil.copyfile(sample / "yield.tsv", site / f"{key}.tsv")
    title = label.split(" · ")[0].replace("m6A", "m⁶A").replace("m5C", "m⁵C")
    for old in ("Conversion analysis", "Sequencing report", "Analysis report"):
        html = html.replace(
            "<b>LITMUS</b>" + old + "</h1>", f"<b>LITMUS</b>{title}</h1>"
        ).replace(
            "<title>LITMUS · " + old + "</title>", f"<title>LITMUS · {title}</title>"
        )
    html = html.replace("</style>", styles + "</style>", 1)
    html = html.replace(
        "</header>",
        f'</header><div class="series"><a href="index.html">← All reports</a><strong>{label}</strong><a href="#length">Length analysis ↓</a></div>',
        1,
    )
    html = html.replace("</nav>", '<a href="#length">By length</a></nav>', 1)
    html = html.replace("</main>", length_panel(key) + "</main>", 1)
    (site / f"{key}.html").write_text(html)
    sample_id, raw, clean, mapped, pct, target, candidates = (
        (sample / "stats.tsv").read_text().split()
    )
    if sample_id != key:
        raise ValueError(key)
    links.append(
        f'<a href="{key}.html"><strong>{label} ↗</strong><span>{int(raw):,} input · {float(pct):.2f}% mapped</span><i><b style="width:{float(pct)}%"></b></i></a>'
    )
(site / "index.html").write_text(f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>LITMUS | Benchmark reports</title>
<style>
body{{margin:2vw auto;color:#17354a;font:15px/1.5 system-ui;max-width:1390px;padding:0 4vw}}
header,footer{{display:flex;gap:1em;align-items:center;flex-wrap:wrap;justify-content:space-between}}
h1{{font-size:clamp(22px,3vw,34px);margin:0}}a{{color:#006962;text-underline-offset:4px}}
nav{{display:grid;grid-template-columns:repeat(3,1fr);gap:12px 2%}}
nav a{{padding:10px 0;text-decoration:none;display:grid;gap:4px}}
nav a:hover strong{{text-decoration:underline}}
span,p{{font-size:13px;color:#49647a}}
i,b{{height:5px;display:block;background:#dde9ee}}b{{background:#008377}}
nav a:last-child b{{background:#765a9d}}
figure{{margin:1em 0;overflow:auto}}img{{width:100%;min-width:960px;display:block}}
footer{{border-top:1px solid #d6e4ea;padding:1em 0;font-size:14px}}
@media(max-width:780px){{nav{{grid-template-columns:repeat(2,1fr)}}nav a{{font-size:13px}}}}
@media(max-width:480px){{nav{{grid-template-columns:1fr;gap:0}}}}
</style><header><h1>LITMUS · Benchmark reports</h1><a href="{repo}/releases/tag/{sif}">{sif} · {data}</a></header>
<p>Choose a library to inspect QC, mapping and candidate sites. Bars show mapped fragments per trimmed input, including single-mate placements and mask layers.</p>
<nav>{"".join(links)}</nav>
<figure><img src="performance.svg" alt="Target R1 mapping by trimmed length, time, memory and paired simulation accuracy"></figure>
<p>Only simulated pairs have known origins. The DNA 4mC sample is a workflow control. Its modification status is unconfirmed.</p>
<footer><a href="{repo}">GitHub ↗</a><a href="{repo}/releases/download/{data}/litmus-{data}.tar.xz">Download {data}</a>
<a href="mixed.html#length">Simulation by length ↗</a><a href="accuracy.tsv">Accuracy · TSV</a><a href="performance.svg">Figure · SVG</a></footer></html>""")
