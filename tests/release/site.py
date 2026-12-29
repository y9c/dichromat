"""Publish self-contained sample reports and aggregate statistics only."""

import csv
import os
import re
import shutil
import sys
from html import escape
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.report_nav import gallery
from src.report_html import logo_letter


def legacy_letter(match):
    # Preserve the bounds of each polygon in pre-upgrade SIF reports.
    points, color = match.groups()
    x, y = zip(*(map(float, pair.split(",")) for pair in points.split()))
    base = {"#d9480f": "A", "#0b7285": "C", "#e8590c": "G", "#57606a": "N"}.get(color)
    if not base:
        return match[0]
    return logo_letter(base, min(x), min(y), max(x) - min(x), max(y) - min(y))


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


def lens(bins, obs):
    total = sum(row[0] for row in bins.values())
    peak = max(row[0] for row in bins.values())
    if not peak:
        return ""
    controls, panels = [], []
    mode = max(bins, key=lambda j: bins[j][0])
    for q, (n, m, t, k) in sorted(bins.items()):
        if not n:
            continue
        active = q == mode
        label = f"{10 * q}–{10 * q + 9} nt"
        controls.append(
            f'<button type="button" data-bin="{q}" aria-pressed="{str(active).lower()}" aria-label="{label}, {n:,} clean reads" style="--freq:{n / peak:.3%}">{10 * q}</button>'
        )
        x = obs[q]
        cells = ""
        for name, num, den in [
            ("Clean input", n, total),
            ("Mapped", m, n),
            ("On target", t, n),
            ("After dedup", k, n),
            ("NS ≥ 2", x[3], x[1]),
            ("MAPQ ≥ 20", x[5], x[4]),
            ("Clip ≥ 5 nt", x[7], t),
        ]:
            rate = f"{num / den:.2%}" if den else "—"
            cells += f"<span>{name}<strong>{rate}</strong>{num:,} / {den:,}</span>"
        panels.append(
            f'<div data-readout="{q}"{"" if active else " hidden"}><b>{label}</b>{cells}</div>'
        )
    return f"""<section class="lens"><h3>Clean read distribution · select a length bin</h3>
    <div class="bins">{"".join(controls)}</div><div aria-live="polite">{"".join(panels)}</div></section>
    <script>
    const lens=document.querySelector('.lens');
    function choose(q){{
      lens.querySelectorAll('button').forEach(b=>b.setAttribute('aria-pressed',b.dataset.bin===q));
      lens.querySelectorAll('[data-readout]').forEach(row=>row.hidden=row.dataset.readout!==q);
      document.querySelectorAll('#length circle[data-q]').forEach(dot=>dot.setAttribute('r',dot.dataset.q===q?5:3));
    }}
    lens.querySelectorAll('button').forEach(b=>{{
      b.onclick=b.onfocus=()=>choose(b.dataset.bin);
      b.onkeydown=e=>{{
        if(e.key==='ArrowRight'||e.key==='ArrowLeft'){{
          e.preventDefault();
          (e.key==='ArrowRight'?b.nextElementSibling:b.previousElementSibling)?.focus();
        }}
      }}
    }});
    document.querySelectorAll('#length circle[data-q]').forEach(dot=>dot.onclick=()=>choose(dot.dataset.q));
    choose(lens.querySelector('[aria-pressed=true]').dataset.bin);
    </script>"""


def alignment_panel(key, bins):
    path = source / key / "alignment.tsv"
    if not path.exists():
        return ""
    shutil.copyfile(path, site / f"{key}-alignment.tsv")
    obs = {q: [0] * 9 for q in bins}
    with path.open() as f:
        for r in csv.DictReader(f, delimiter="\t"):
            n, ns, mq, soft, k = (
                int(r[h]) for h in ("nt", "NS", "MAPQ", "soft_clip_nt", "count")
            )
            x = obs[n // 10]
            x[0] += k
            if ns >= 0:
                x[1] += k
                x[2] += k * (ns == 0)
                x[3] += k * (ns >= 2)
            if mq != 255:
                x[4] += k
                x[5] += k * (mq >= 20)
            x[6] += k * (soft > 0)
            x[7] += k * (soft >= 5)
            x[8] += k * soft
    if any(v[0] != bins[q][2] for q, v in obs.items()):
        raise ValueError("Misaligned target denominators")
    charts = []
    for title, fields in [
        ("After assignment", [("On target", 2, 0), ("After dedup", 3, 0)]),
        ("Unexpected substitutions", [("NS = 0", 2, 1), ("NS ≥ 2", 3, 1)]),
        (
            "Alignment quality",
            [("MAPQ ≥ 20", 5, 4), ("Soft clipping", 6, 0), ("Clip ≥ 5 nt", 7, 0)],
        ),
    ]:
        series = bins if title == "After assignment" else obs
        out = []
        first, last = min(bins), max(bins)

        def x(q):
            return 42 + 290 * (q - first) / (last - first) if last > first else 187

        for y in (0, 25, 50, 75, 100):
            out.append(
                f'<path d="M42 {122 - y}H332" stroke="#dae6ea"/><text x="36" y="{126 - y}" text-anchor="end">{y}</text>'
            )
        for q in sorted(bins):
            if q in (first, last) or (q - first) % 2 == 0 and last - q >= 2:
                out.append(
                    f'<text x="{x(q)}" y="141" text-anchor="middle">{10 * q}</text>'
                )
        legend = []
        for (name, col, den), color in zip(fields, ("#00796e", "#795292", "#b55721")):
            legend.append(f'<span style="color:{color}">● {name}</span>')
            prev = None
            for q, row in sorted(series.items()):
                d = row[den]
                if not d:
                    prev = None
                    continue
                y = 122 - 100 * row[col] / d
                if prev and q == prev[0] + 1:
                    out.append(
                        f'<path d="M{x(prev[0])} {prev[1]}L{x(q)} {y}" stroke="{color}" stroke-width="1.6"/>'
                    )
                prev = q, y
                fill = color if d >= 500 else "white"
                out.append(
                    f'<circle data-q="{q}" cx="{x(q)}" cy="{y}" r="3" stroke="{color}" fill="{fill}"><title>{name} · {q * 10}–{q * 10 + 9} nt · {row[col]:,} / {d:,} ({row[col] / d:.2%})</title></circle>'
                )
        charts.append(
            f'<figure><h3>{title} (%)</h3><svg viewBox="0 0 360 154" role="img" aria-label="{title}">{"".join(out)}</svg><figcaption>{"".join(legend)}</figcaption></figure>'
        )
    return f"""<div class="plots">{"".join(charts)}</div>
    {lens(bins, obs)}
    <p>Ticks mark the start of each 10 nt bin. Open circles indicate fewer than 500 observations. Assignment uses all clean R1s. NS, MAPQ and clipping use primary target R1s before deduplication. Missing NS and unavailable MAPQ (255) are excluded from their respective denominators. NS counts unexpected substitutions per end, before pair weighting.</p>
    <a href="{key}-alignment.tsv">Download joint counts by length, NS, MAPQ and soft clipping ↓</a>"""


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

    lines = []
    for q, (n, m, t, k) in sorted(bins.items()):
        if not n:
            continue
        # All three fractions use the same denominator, including unassigned reads.
        cells = "".join(f"<td>{v / n:.1%}</td>" for v in (m, t, k))
        lines.append(f"<tr><th>{10 * q}–{10 * q + 9}</th><td>{n:,}</td>{cells}</tr>")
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
    {alignment_panel(key, bins)}
    <details><summary>Exact yields by length</summary><p>Each percentage uses all clean R1 or single reads in that bin. Mapped includes mask layers. Target includes transcript and genome hits. Retained counts target reads after deduplication.</p>
    <div class="scroll"><table><thead><tr><th>Length (nt)</th><th>Clean</th><th>Mapped</th><th>Target</th><th>Retained</th></tr></thead><tbody>{"".join(lines)}</tbody></table></div>
    <a href="{key}.tsv">Download counts by nucleotide ↓</a></details></div>"""


styles = """
#length circle[data-q]{cursor:pointer}
.lens{margin:18px 0;border-block:1px solid #d1e1e5;padding:12px 0}
.lens .bins{display:flex;gap:3px;overflow:auto;padding:3px 0}
.lens button{flex:1;min-width:32px;cursor:pointer;color:#355769;border:0;background:white;font:12px system-ui;padding:3px}
.lens button:before{content:"";display:block;height:48px;margin-bottom:4px;background:linear-gradient(to top,#84bdb8 var(--freq),#f1f6f7 var(--freq))}
.lens button[aria-pressed=true],.lens button:hover{background:#006e66;color:white}
.lens button:focus-visible{outline:2px solid #be7124;outline-offset:-2px}
.lens [data-readout]:not([hidden]){display:grid;grid-template-columns:repeat(8,1fr);gap:10px;padding:12px;background:#f2f7f8;align-items:center;font:12px system-ui;color:#496274;font-variant-numeric:tabular-nums}
.lens strong,.lens b{display:block;color:#163549;font-size:18px}
.lens b{color:#00796e}
@media(max-width:1050px){.lens [data-readout]:not([hidden]){grid-template-columns:repeat(4,1fr)}}
@media(max-width:620px){.lens [data-readout]:not([hidden]){grid-template-columns:repeat(2,1fr)}}
#length .scroll{overflow:auto}#length table{min-width:700px}
#length tbody th{position:static;text-align:left}#length td{font:13px system-ui;font-variant-numeric:tabular-nums}
#length .split{display:flex;height:12px;min-width:160px}#length i{background:#097e75}
#length i+i{background:#c56a32}#length i+i+i{background:#becdd6}
#length thead th:nth-child(3){color:#00796e}#length .scroll:first-of-type table:has(.split) thead th:nth-child(4){color:#b55824}
#length p{font-size:13px;color:#425f74;max-width:100ch}
.series{display:flex;align-items:center;flex-wrap:wrap;gap:8px 22px;padding:8px 3%;background:#eff6f6;font-size:13px}
.series strong{margin-right:auto}.series a{text-decoration:underline}
@media screen and (min-width:720px){
 .series{padding:0;background:none;font-size:12px;gap:12px}
 header h1{font-size:clamp(17px,2vw,21px)}
 header b{margin-right:10px}
 header .meta{order:3;font-size:11px}
 .lens [data-readout]:not([hidden]){gap:6px;padding:8px}
 .lens{margin:10px 0;padding:6px 0}
 .lens button:before{height:38px}
}
@media(max-width:719px){.series{width:100%}}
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
        f'<div class="series"><a href="index.html">← All reports</a><strong>{"Paired-end" if label.endswith("PE") else "Single-end"}</strong></div></header>',
        1,
    )
    html = re.sub(
        r'<polygon points="([0-9., ]+)" fill="(#[a-f0-9]+)" opacity="0.92"/>',
        legacy_letter,
        html,
    )
    html = gallery(html, length_panel(key))
    (site / f"{key}.html").write_text(html)
    sample_id, raw, clean, mapped, pct, target, candidates, q05 = (
        (sample / "stats.tsv").read_text().split()
    )
    if sample_id != key:
        raise ValueError(key)
    links.append(
        f'<a href="{key}.html"><strong>{label} ↗</strong><span>{int(raw):,} input · {float(pct):.2f}% mapped · {int(candidates):,} candidates · {int(q05):,} at q ≤ 0.05</span></a>'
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
nav a{{border-top:1px solid #d6e4ea}}

figure{{margin:1em 0;overflow:auto}}img{{width:100%;min-width:960px;display:block}}
footer{{border-top:1px solid #d6e4ea;padding:1em 0;font-size:14px}}
@media(min-width:720px) and (max-width:1280px){{body{{padding:0 2vw}}img{{min-width:0}}nav a{{font-size:14px}}}}
@media(max-width:719px){{nav{{grid-template-columns:repeat(2,1fr)}}nav a{{font-size:13px}}}}
@media(max-width:480px){{nav{{grid-template-columns:1fr;gap:0}}}}
</style><header><h1>LITMUS · Benchmark reports</h1><a href="{repo}/releases/tag/{sif}">{sif} · {data}</a></header>
<p>Choose a library to inspect QC, mapping and candidate sites. Mapping rates use trimmed input, including single-mate placements and mask layers.</p>
<nav>{"".join(links)}</nav>
<figure><img src="performance.svg" alt="Target R1 mapping by trimmed length, time, memory and paired simulation accuracy"></figure>
<p>Only simulated pairs have known origins. The DNA 4mC sample is a workflow control. Its modification status is unconfirmed.</p>
<footer><a href="{repo}">GitHub ↗</a><a href="{repo}/releases/download/{data}/litmus-{data}.tar.xz">Download {data}</a>
<a href="mixed.html#length">Simulation by length ↗</a><a href="accuracy.tsv">Accuracy · TSV</a><a href="performance.svg">Figure · SVG</a></footer></html>""")
