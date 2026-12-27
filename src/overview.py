"""Offline, run-level summary. Keep mapping decisions separate from BAM record counts."""

import csv
import json
import math
import re
from collections import Counter
from html import escape
from pathlib import Path


def rows(path):
    if path.exists():
        with path.open() as f:
            yield from csv.DictReader(
                (line for line in f if not line.startswith("#")), delimiter="\t"
            )


def percent(n, d):
    return f"{100 * n / d:.2f}%" if d else "—"


def qc_rate(value):
    try:
        rate = float(value)
    except (ValueError, TypeError):
        return "—"
    return percent(rate, 1) if math.isfinite(rate) else "—"


def bars(title, values, total, color=""):
    items = []
    for name, n in values:
        scale = 100 * n / total if total else 0
        items.append(
            f'<div class="meter"><span>{escape(name)}</span><i><b style="width:{scale:.4f}%"></b></i>'
            f"<strong>{n:,}</strong><small>{percent(n, total)}</small></div>"
        )
    return f'<article class="{color}"><h2>{title}</h2>{"".join(items)}</article>'


def build(root, base, runs):
    internal = root / "internal_files"
    stats = internal / "stats"
    clean = mapped = raw = target = retained = 0
    layers, modes, captures = Counter(), set(), set()
    assay = {"A": "A → G", "C": "C → T"}.get(base, base)
    for run in runs:
        f = stats / "map" / (run + ".summary")
        text = f.read_text()
        total = re.search(r"Total (reads|pairs):\s*(\d+)", text)
        missed = re.search(r"Aligned [^\n]*?0 time:\s*(\d+)", text)
        if not total or not missed:
            raise ValueError(f"Missing mapping counts in {f}")
        n = int(total[2])
        modes.add(total[1])
        clean += n
        mapped += n - int(missed[1])
        for key, count in re.findall(
            r"^\s*([^:\n]+):\s*(\d+)\s*$",
            text.partition("Per-layer claimed reads:")[2],
            re.M,
        ):
            layers[key.strip()] += int(count)
        f = internal / "qc/trimming" / (run + "_mqc.tsv")
        data = json.loads(f.read_text())
        raw += data["read_counts"]["input"]
        captures.update(
            str(x["value"])
            for x in (data.get("barcode") or {}).get("parts", [])
            if x["kind"] == "capture"
        )
    samples = []
    for name in sorted(set(runs.values())):
        f = stats / "count" / (name + ".tsv")
        with f.open() as stream:
            counts = {k: int(v) for k, v in csv.reader(stream, delimiter="\t") if v}
        target += sum(counts.get(k + "_Passed", 0) for k in ("Transcript", "Genome"))
        retained += sum(counts.get(k + "_Dedup", 0) for k in ("Transcript", "Genome"))
        samples.append(f.stem)
    if not samples:
        return ""
    unit = next(iter(modes)) if len(modes) == 1 else "fragments"
    hist, motifs = Counter(), Counter()
    calls = 0
    support, coverage, evidence = Counter(), Counter(), Counter()
    filtered = root / "report_sites/filtered.tsv"
    if not filtered.exists():
        raise FileNotFoundError(filtered)

    def count(value):
        return 0 if value in (None, "", "NA", "NaN", ".") else int(float(value))

    for row in rows(filtered):
        calls += 1
        depth = 0
        for sample in samples:
            n = count(row.get("Depth_" + sample))
            if n > 0:
                depth += n
                support[sample] += 1
                coverage[sample] += n
                evidence[sample] += count(row.get("Uncon_" + sample))
        hist[sum(depth >= x for x in [20, 50, 100, 500])] += 1
        motifs[row.get("Motif3") or "Unknown"] += 1
    results = "".join(
        f"<tr><td>{escape(s)}</td><td>{support[s]:,}</td><td>{coverage[s]:,}</td><td>{evidence[s]:,}</td><td>{percent(evidence[s], coverage[s])}</td></tr>"
        for s in samples
    )
    qc = []
    for name in samples:
        f = internal / "qc/rnaseq" / (name + ".metrics.tsv")
        if not f.exists():
            continue
        with f.open() as stream:
            metrics = dict(
                r[:2] for r in csv.reader(stream, delimiter="\t") if len(r) >= 2
            )
        qc.append(
            "<tr><td>"
            + escape(metrics.get("Sample", f.stem))
            + "</td>"
            + "".join(
                "<td>" + qc_rate(metrics.get(k)) + "</td>"
                for k in (
                    "High Quality Rate",
                    "Exonic Rate",
                    "Intronic Rate",
                    "Intergenic Rate",
                    "Base Mismatch",
                )
            )
            + "</tr>"
        )
    stages = []
    for f in (root / ".snakemake/benchmarks").glob("*.benchmark.txt"):
        if f.name.startswith(("all.", "final_report.")):
            continue
        for r in rows(f):
            if r.get("s", "").replace(".", "", 1).isdigit():
                rss = r.get("max_rss", "")
                stages.append((float(r["s"]), f.name.split(".benchmark")[0], rss))
    config = root / "mapping.generated.yaml"
    pipeline = ""
    if config.exists():
        import yaml

        cfg = yaml.safe_load(config.read_text())
        pipeline = "  →  ".join(
            escape(str(x["key"])) + " <b>" + escape(str(x.get("scheme", ""))) + "</b>"
            for x in cfg.get("layers", [])
        )
        pipeline += " &nbsp; / &nbsp; Library " + escape(str(cfg.get("library", "—")))
    if captures:
        pipeline += (
            " &nbsp; / &nbsp; Capture " + escape(", ".join(sorted(captures))) + " nt"
        )
    cards = [
        (f"Input {unit}", f"{raw:,}", "Raw FASTQ"),
        ("After trimming", f"{clean:,}", percent(clean, raw) + " of input"),
        ("Mapped", percent(mapped, clean), f"{mapped:,} of {clean:,}"),
        ("Target after dedup", f"{retained:,}", percent(retained, raw) + " of input"),
        ("Candidate sites", f"{calls:,}", "Filtered across samples"),
    ]
    header = "".join(
        f"<div><span>{k}</span><strong>{v}</strong><small>{d}</small></div>"
        for k, v, d in cards
    )
    flow = bars(
        "Fragment retention · raw input",
        [
            ("Input", raw),
            ("Trimmed", clean),
            ("Mapped", mapped),
            ("Target", target),
            ("Deduplicated", retained),
        ],
        raw,
    )
    layer = bars(
        "Layer assignment · trimmed input",
        list(layers.items()) + [("Unmapped", clean - mapped)],
        clean,
        "blue",
    )
    dist = bars(
        "Candidate depth · pooled",
        [
            (k, hist[i])
            for i, k in enumerate(["<20×", "20–49×", "50–99×", "100–499×", "≥500×"])
        ],
        calls,
        "blue",
    )
    motif = bars("Top candidate motifs", motifs.most_common(5), calls)
    perf = "".join(
        f"<tr><td>{escape(k)}</td><td>{s:,.1f}</td><td>{escape(rss)}</td></tr>"
        for s, k, rss in sorted(stages, reverse=True)[:6]
    )
    return f"""<div class="context">{escape(assay)} &nbsp; / &nbsp; {escape(", ".join(samples))} &nbsp; · &nbsp; {pipeline}</div>
<div class="stats">{header}</div><div class="spread">{flow}{layer}</div>
<p class="note">Mapping includes mask layers. Target counts use primary R1 or single reads from transcript and genome BAMs. A retained R1 may lack a mapped mate.</p>
<div class="spread">{dist}{motif}</div>
<article><table><thead><tr><th>Sample</th><th>Covered candidates</th><th>Total depth</th><th>Unconverted</th><th>Unconverted / depth</th></tr></thead><tbody>{results}</tbody></table></article>
<p class="note">Filtered candidates only. The pooled unconverted fraction is conditional on site selection and does not estimate global modification abundance. Motifs show counts without background correction.</p>
<div class="spread"><article><h2>Genome BAM · RNA QC</h2><table><thead><tr><th>Sample</th><th>High quality</th><th>Exonic</th><th>Intronic</th><th>Intergenic</th><th>Mismatch</th></tr></thead><tbody>{"".join(qc)}</tbody></table></article>
<article><h2>Longest jobs · sampled resources</h2><table><thead><tr><th>Rule</th><th>Seconds</th><th>RSS (MiB)</th></tr></thead><tbody>{perf}</tbody></table></article></div>"""


STYLE = """
:root{color-scheme:light;--bg:#fff;--fg:#142e43;--muted:#50697c;--line:#cfdee6;--line2:#e2ebef;--head:#f2f7f9;--zebra:#f8fbfc;--chip:#e6f4f4;--accent:#00796f;--pass:#087453;--warn:#955b00;--fail:#bb3741}
body{font-variant-numeric:tabular-nums;max-width:1440px;margin:auto}
header{background:white;color:var(--fg);padding:18px 3% 8px;border-top:4px solid var(--accent)}
header b,.context b{color:var(--accent)}
header b{letter-spacing:2px;margin-right:18px}
header .meta,.context,.note,small{color:var(--muted)}
nav{background:white;padding:0 3%;overflow:auto;flex-wrap:nowrap;gap:22px}
nav a{border:none;border-radius:0;padding:9px 0;white-space:nowrap;font-weight:600;border-bottom:3px solid transparent}
nav a[aria-current]{border-color:var(--accent);color:var(--accent)}
main{max-width:none;padding:14px 3%}
.context{font-size:13px;overflow-wrap:anywhere}
.stats,.spread{display:grid;gap:12px 3%}
.stats{grid-template-columns:repeat(5,1fr);padding:14px 0;border-bottom:1px solid var(--line)}
.stats span{font-size:13px;font-weight:600}
.stats strong{display:block;font-size:clamp(20px,2vw,30px);line-height:1.25;letter-spacing:-.5px}
.stats div:nth-child(3) strong,.stats div:last-child strong{color:var(--accent)}
.stats small,.note,small{font-size:12px}
.spread{grid-template-columns:repeat(2,minmax(0,1fr))}
article,.panel{overflow-x:auto}
summary{cursor:pointer;color:var(--accent);font-weight:600;padding:4px 0}
article h2,.panel h2{margin:15px 0 8px;font-size:16px;border-bottom:1px solid var(--line)}
.meter{display:grid;grid-template-columns:23% 1fr 18% 15%;gap:2%;align-items:center;font-size:13px;line-height:1.95;text-align:right}
.meter span{text-align:left;overflow-wrap:anywhere}
.meter i,.meter b{display:block;height:8px;background:#edf3f5;border-radius:2px}
.meter b{background:#06887b}.blue .meter b{background:#4474b4}
.note{margin:8px 0 0;padding:6px 0;border-bottom:1px solid var(--line2)}
th,td{border-width:0 0 1px;padding:5px 7px}th{top:0}
.panel>section{overflow:auto}
@media(max-width:900px){.spread{grid-template-columns:100%}.stats{grid-template-columns:repeat(3,1fr)}}
@media(max-width:570px){.stats{grid-template-columns:repeat(2,1fr)}.meter{font-size:12px;grid-template-columns:26% 1fr 19% 17%}header h1{font-size:17px}}
@media print{.panel[hidden]{display:block}.panel{break-before:page;overflow:visible}.panel:first-child{break-before:auto}article,svg,tr{break-inside:avoid}*{print-color-adjust:exact}nav{display:none}th,td{white-space:normal;overflow-wrap:anywhere;font-size:9px}}
"""

NAV = """<script>
function showPage(){
 const target=document.getElementById(location.hash.slice(1));
 const active=target?.closest('.panel')||document.querySelector('.panel');
 document.querySelectorAll('.panel').forEach(p=>p.hidden=p!==active);
 document.querySelectorAll('nav a').forEach(a=>{
 if(a.hash==='#'+active.id)a.setAttribute('aria-current','page');
 else a.removeAttribute('aria-current');
 });
 if(target && target!==active)target.scrollIntoView();else window.scrollTo(0,0);
}
window.addEventListener('hashchange',showPage);showPage();
</script>"""


def render(root, base, runs, bodies, styles, script, stamp):
    version = (Path(__file__).resolve().parents[1] / "VERSION").read_text().strip()
    labels = [
        "Overview",
        "Trimmed reads",
        "Unmapped reads",
        "Mapping & dedup",
        "Sites & motifs",
        "RNA QC",
    ]
    if len(bodies) != len(labels) - 1:
        raise ValueError("Expected five report sections")
    panels = [build(root, base, runs), *bodies]
    panels[3] = (
        '<p class="note">Sample counts use one R1 or single read per fragment. Deduplication logs count individual reads. Mapping summaries include pairs with only R2 retained.</p>'
        + panels[3]
    )
    panels[-1] = (
        '<p class="note">Metrics apply to the final genomic BAM. Mapping rates here exclude reads discarded upstream.</p>'
        + panels[-1]
    )
    links, content = [], []
    for i, (label, body) in enumerate(zip(labels, panels)):
        key = ["summary", "trim", "unmapped", "mapping", "sites", "rna"][i]
        body = re.sub(r'(?<![-\w])(id="|href="#)', lambda m: m[1] + key + "-", body)
        links.append(f'<a href="#{key}">{label}</a>')
        content.append(f'<div class="panel" id="{key}">{body}</div>')
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>LITMUS · Analysis report</title>
<style>{styles}{STYLE}</style></head><body><header><h1><b>LITMUS</b>Modification analysis</h1>
<div class="meta">Report v{escape(version)} &nbsp; · &nbsp; {stamp}</div></header>
<nav>{"".join(links)}</nav><main>{"".join(content)}</main>{script}{NAV}</body></html>"""
