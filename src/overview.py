"""Offline, run-level summary. Keep mapping decisions separate from BAM record counts."""

import csv

if __package__:
    from .diagnostics import composition, evidence_grid, footprint
    from .figures import figures, site_charts
else:
    from diagnostics import composition, evidence_grid, footprint
    from figures import figures, site_charts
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
            f'<small title="{n:,}">{percent(n, total)}</small></div>'
        )
    return f'<article class="{color}"><h2>{title}</h2>{"".join(items)}</article>'


def build(root, base, runs, summary="", panels=None):
    internal = root / "internal_files"
    stats = internal / "stats"
    clean = mapped = raw = target = retained = 0
    mapping_rows = []
    checks = []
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
        mapping_rows.append((run, n, n - int(missed[1])))
        clean += n
        mapped += n - int(missed[1])
        for key, count in re.findall(
            r"^\s*([^:\n]+):\s*(\d+)\s*$",
            text.partition("Per-layer claimed reads:")[2],
            re.MULTILINE,
        ):
            layers[key.strip()] += int(count)
        f = internal / "qc/trimming" / (run + "_mqc.tsv")
        data = json.loads(f.read_text())
        raw += data["read_counts"]["input"]
        if data["read_counts"].get("output", n) != n:
            checks.append(escape(run) + " · trim output and mapping input differ")
        if n and int(missed[1]) > n / 2:
            checks.append(
                escape(run)
                + " · more than half of mapping inputs are unmapped. Check library orientation and reference."
            )
        captures.update(
            str(x["value"])
            for x in (data.get("barcode") or {}).get("parts", [])
            if x["kind"] == "capture"
        )
    outcomes = []
    samples = []
    for name in sorted(set(runs.values())):
        f = stats / "count" / (name + ".tsv")
        with f.open() as stream:
            counts = {k: int(v) for k, v in csv.reader(stream, delimiter="\t") if v}
        target += sum(counts.get(k + "_Passed", 0) for k in ("Transcript", "Genome"))
        retained += sum(counts.get(k + "_Dedup", 0) for k in ("Transcript", "Genome"))
        outcomes.append(composition(name, counts))
        samples.append(f.stem)
    if not samples:
        return ""
    unit = next(iter(modes)) if len(modes) == 1 else "fragments"
    hist, motifs = Counter(), Counter()
    grid = Counter()
    calls = 0
    support, coverage, evidence = Counter(), Counter(), Counter()
    filtered = root / "report_sites/filtered.tsv"
    if not filtered.exists():
        raise FileNotFoundError(filtered)

    def count(value):
        return 0 if value in (None, "", "NA", "NaN", ".") else int(float(value))

    with filtered.open() as file:
        data = csv.reader(file, delimiter="\t")
        header = next(data, [])
        if header:
            site_samples = [
                k[6:]
                for k in header
                if k.startswith("Depth_") and "Uncon_" + k[6:] in header
            ]
            indices = [
                (
                    sample,
                    header.index("Depth_" + sample),
                    header.index("Uncon_" + sample),
                )
                for sample in site_samples
            ]
            motif_idx = header.index("Motif3") if "Motif3" in header else None
            for row in data:
                if not row:
                    continue
                calls += 1
                depth = unconverted = 0
                for sample, di, ui in indices:
                    n = count(row[di])
                    if n > 0:
                        depth += n
                        support[sample] += 1
                        coverage[sample] += n
                        u = count(row[ui])
                        unconverted += u
                        evidence[sample] += u
                band = (depth >= 20) + (depth >= 50) + (depth >= 100) + (depth >= 500)
                hist[band] += 1
                if depth and 0 <= unconverted <= depth:
                    grid[band, min(9, 10 * unconverted // depth)] += 1
                motifs[
                    (row[motif_idx] if motif_idx is not None else "") or "Unknown"
                ] += 1
    if header and site_samples:
        result_names = site_samples
    else:
        result_names = samples
    results = "".join(
        f"<tr><td>{escape(s)}</td><td>{support[s]:,}</td><td>{coverage[s]:,}</td><td>{evidence[s]:,}</td><td>{percent(evidence[s], coverage[s])}</td></tr>"
        for s in result_names
    )
    qc = []
    bam_plots = []
    for name in samples:
        f = internal / "qc/rnaseq" / (name + ".metrics.tsv")
        if not f.exists():
            continue
        with f.open() as stream:
            metrics = dict(
                r[:2] for r in csv.reader(stream, delimiter="\t") if len(r) >= 2
            )
        fields = [
            ("High quality", "High Quality Rate"),
            ("Exonic", "Exonic Rate"),
            ("Intronic", "Intronic Rate"),
            ("Intergenic", "Intergenic Rate"),
            ("Mismatch", "Base Mismatch"),
        ]
        values = []
        for label, key in fields:
            if qc_rate(metrics.get(key)) != "—":
                values.append((label, float(metrics[key])))
        if values:
            bam_plots.append(bars("Genome BAM · " + escape(name), values, 1, "blue"))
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

    def compact(v):
        return (
            f"{v / 1e6:.2f}M"
            if v >= 1e6
            else f"{v / 1000:.1f}k"
            if v >= 1000
            else str(v)
        )

    cards = [
        (f"Input {unit}", compact(raw), f"{raw:,} raw"),
        ("Trim retention", percent(clean, raw), f"{clean:,} / {raw:,}"),
        ("Mapping rate", percent(mapped, clean), f"{mapped:,} / {clean:,} trimmed"),
        (
            "Target retention",
            percent(retained, raw),
            f"{retained:,} after dedup / {raw:,} raw",
        ),
        ("Candidate sites", compact(calls), f"{calls:,} filtered loci"),
    ]
    header = "".join(
        f'<div title="{d}"><span>{k}</span><strong>{v}</strong></div>'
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
        for s, k, rss in sorted(stages, reverse=True)
    )
    rates = "".join(
        f'<div class="meter" title="{m:,} / {n:,}"><span>{escape(r)}</span><i><b style="width:{100 * m / n if n else 0}%"></b></i><small>{percent(m, n)}</small></div>'
        for r, n, m in mapping_rows
    )

    def job_label(k):
        for prefix, label in [
            ("map_cascade", "Mapping"),
            ("run_countmut", "CountMut"),
            ("liftover_bam", "Liftover"),
            ("rnaseq_qc", "RNA QC"),
            ("report_sites", "Site report"),
            ("drop_duplicates", "Markdup"),
            ("trim", "CutSeq"),
        ]:
            if k.startswith(prefix):
                return label
        return k.replace("_", " ")[:16]

    mapping_panel = f"<article><h2>Mapping · by run</h2>{rates}</article>"
    extra = evidence_grid(grid) or mapping_panel
    timing = "".join(
        f'<div class="meter"><span>{escape(job_label(k))}</span><i title="{escape(k)}"><b style="width:{100 * t / (max(stages)[0] or 1)}%"></b></i><small>{t:.1f}s</small></div>'
        for t, k, _ in sorted(stages, reverse=True)[:5]
    )
    if not timing:
        timing = "<small>No job timings recorded.</small>"
    if panels is not None:
        panels["mapping"] = (
            '<div class="plots">'
            + "".join(outcomes)
            + mapping_panel
            + footprint(stages)
            + "</div>"
        )
        panels["sites"] = evidence_grid(grid)
        panels["bam"] = "".join(bam_plots)
    if not calls:
        checks.append(
            "No candidates passed. Check covered sites and depth in Sites &amp; motifs."
        )
    notices = "".join(f'<p class="note warn">{msg}</p>' for msg in checks)
    return f"""<div class="context">{escape(assay)} &nbsp; / &nbsp; {escape(", ".join(samples))} &nbsp; · &nbsp; {pipeline}</div>
<div class="stats">{header}</div>{notices}{summary}
<div class="plots">{flow}{layer}<article><h2>Longest jobs · seconds</h2>{timing}</article>{dist}{motif}{extra}</div>
<p class="note">Mapping includes mask layers and uses trimmed input. Target retention uses deduplicated transcript and genome R1 or single reads per raw input. Inserts require both mates in one exon.</p>
<details><summary>Exact counts, sample QC and job resources</summary>

<p>{" · ".join(f"{k} {d}" for k, _, d in cards)}</p>
<article><table><thead><tr><th>Sample</th><th>Covered candidates</th><th>Total depth</th><th>Unconverted</th><th>Unconverted / depth</th></tr></thead><tbody>{results}</tbody></table></article>
<p class="note">Filtered candidates only. The pooled unconverted fraction is conditional on site selection and does not estimate global modification abundance. Motifs show counts without background correction.</p>
<div class="spread"><article><h2>Genome BAM · QC</h2><table><thead><tr><th>Sample</th><th>High quality</th><th>Exonic</th><th>Intronic</th><th>Intergenic</th><th>Mismatch</th></tr></thead><tbody>{"".join(qc)}</tbody></table></article>
<article><h2>Job resources</h2><table><thead><tr><th>Rule</th><th>Seconds</th><th>RSS (MiB)</th></tr></thead><tbody>{perf}</tbody></table></article></div></details>"""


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
.plots,.flags{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:0 2.4%}
.plots article h2,figure h3{font-size:14px;margin:12px 0 5px;letter-spacing:.1px}
figure{margin:0;min-width:0;break-inside:avoid}
figure svg{width:100%;display:block;max-height:175px;overflow:visible}
figure text{font:11px Arial;fill:#435b71}
figcaption,.flags{font-size:12px}
figcaption span{margin-right:8px;display:inline-block}
.flags div{padding:4px 0;border-bottom:1px solid var(--line2)}
.flags span{float:right;margin-left:5px}
select{margin-top:8px}
.meter{grid-template-columns:31% 1fr 19%;line-height:1.8;font-size:12px}
.meter strong{display:none}
.stats{padding:8px 0}
.stats strong{font-size:24px}
details{margin:7px 0}
.slice{fill:transparent;cursor:crosshair}
.slice:hover,.slice.selected{fill:#00847524}
figure{position:relative}
figure svg{max-height:205px}
figure h3{color:#17394c}
figcaption{color:var(--muted);line-height:1.45}
.plots{row-gap:10px;margin:8px 0 14px}
.plots>*{min-width:0}
.plots article h2,figure h3{font-size:14px;line-height:1.4;padding:5px 0;border:0;margin:0}
.plots>article,.plots>figure{border-top:1px solid var(--line);padding-top:5px}
.stats{border:0;gap:12px;padding:14px 0}
.stats>div{background:#f1f6f7;padding:9px 12px;border-radius:5px}
.stats span{color:var(--muted);font-size:12px}
.stats strong{font-size:clamp(19px,2vw,27px)}
.stats div:nth-child(3),.stats div:last-child{background:#e7f5f2}
.flags{gap:4px 16px;margin:8px 0 16px}
.flags span{padding:0 5px;border-radius:3px;font-size:11px;font-weight:600}
.flags .pass{background:#e5f4ef;color:#05634f}
.flags .warn{background:#fff0d7;color:#874b0e}
.flags .fail{background:#fbe7e1;color:#a53b20}
.panel{overflow:visible}
.panel>section,.panel>details,.panel>table,article{overflow-x:auto}
.panel>table{display:block}
.note{line-height:1.55}
#probe{position:fixed;z-index:30;max-width:min(350px,92vw);background:#132f43;color:white;padding:7px 11px;font-size:12px;line-height:1.5;border-radius:4px;pointer-events:none}
nav a:focus-visible,figure:focus-visible{outline:2px solid var(--accent);outline-offset:-2px}
nav a{padding:11px 0}
@media(max-width:640px){header{padding-top:10px;gap:3px}nav{gap:16px}main{padding-top:9px}.stats{gap:6px}.stats>div{padding:7px}figure svg{max-height:none}.context{font-size:12px}}
@media print{#probe{display:none}.stats>div{padding:4px}}
@media(max-width:1030px){.plots,.flags{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:640px){.plots,.flags{grid-template-columns:100%}}
@media(max-width:900px){.spread{grid-template-columns:100%}.stats{grid-template-columns:repeat(3,1fr)}}
@media(max-width:570px){.stats{grid-template-columns:repeat(2,1fr)}.meter{font-size:12px;grid-template-columns:26% 1fr 19% 17%}header h1{font-size:17px}}
@media print{.panel[hidden]{display:block}.panel{break-before:page;overflow:visible}.panel:first-child{break-before:auto}article,svg,tr{break-inside:avoid}*{print-color-adjust:exact}nav{display:none}th,td{white-space:normal;overflow-wrap:anywhere;font-size:9px}}
"""

NAV = """<script>
const probe=document.createElement('output');
probe.id='probe';probe.hidden=true;document.body.append(probe);
function hideProbe(){
 probe.hidden=true;document.querySelector('.slice.selected')?.classList.remove('selected');
}
function readPoint(el,x,y){
 hideProbe();
 if(el.matches('.slice'))el.classList.add('selected');
 probe.textContent=el.dataset.tip;probe.hidden=false;
 probe.style.left=Math.max(4,Math.min(innerWidth-probe.offsetWidth-6,x+10))+'px';
 probe.style.top=(y>probe.offsetHeight+14?y-probe.offsetHeight-10:y+14)+'px';
}
document.querySelectorAll('figure svg').forEach(svg=>{
 const points=Array.from(svg.querySelectorAll('title'),title=>{
  const el=title.parentElement;el.dataset.tip=title.textContent;title.remove();return el;
 });
 if(!points.length)return;
 svg.setAttribute('tabindex','0');
 svg.setAttribute('aria-description','Use left and right arrows to inspect values.');
 let i=-1;
 svg.addEventListener('keydown',e=>{
  if(e.key==='Escape')return hideProbe();
  if(!['ArrowLeft','ArrowRight'].includes(e.key))return;
  e.preventDefault();i=(i+(e.key==='ArrowRight'?1:-1)+points.length)%points.length;
  const r=points[i].getBoundingClientRect();readPoint(points[i],r.left+r.width/2,r.top);
 });
 svg.addEventListener('blur',hideProbe);
});
document.addEventListener('pointermove',e=>{
 const el=e.target.closest('[data-tip]');
 if(el)readPoint(el,e.clientX,e.clientY);else if(!probe.hidden)hideProbe();
});
document.addEventListener('pointerdown',e=>{
 const el=e.target.closest('[data-tip]');
 if(el)readPoint(el,e.clientX,e.clientY);else hideProbe();
});
window.addEventListener('scroll',hideProbe,true);
function showPage(){
 const target=document.getElementById(location.hash.slice(1));
 const active=target?.closest('.panel')||document.querySelector('.panel');
 document.querySelectorAll('.panel').forEach(p=>p.hidden=p!==active);
 document.querySelectorAll('nav a').forEach(a=>{
 if(a.hash==='#'+active.id)a.setAttribute('aria-current','page');
 else a.removeAttribute('aria-current');
 });
 if(target && target!==active){
 for(let p=target.parentElement;p;p=p.parentElement)if(p.tagName==='DETAILS')p.open=true;
 target.scrollIntoView();
 }else window.scrollTo(0,0);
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
        "Genome QC",
    ]
    if len(bodies) != len(labels) - 1:
        raise ValueError("Expected five report sections")
    summary, trim, unmapped, rna = figures(root, runs)
    supplemental = {}
    panels = [build(root, base, runs, summary, supplemental), *bodies]
    for i, plots in [(1, trim), (2, unmapped), (5, rna)]:
        if plots:
            panels[i] = (
                plots
                + "<details><summary>Full QC details</summary>"
                + panels[i]
                + "</details>"
            )
    diagnostics = []
    audit = root / "report_sites/filtered.tsv.audit.json"
    if audit.exists():
        a = json.loads(audit.read_text())
        diagnostics.append(
            "<div>"
            + bars(
                "Candidate screen · eligible loci",
                [
                    ("Eligible", a["eligible"]),
                    (f"Depth >{a['min_depth']}", a["depth"]),
                    (f"Fraction ≥{a['min_ratio']:.0%}", a["fraction"]),
                    ("Retained", a["kept"]),
                ],
                a["eligible"],
                "blue",
            )
            + "<small>Sequential gates in at least one library. Retained loci exceed model background with p &lt; 1. This is not a significance test cutoff.</small></div>"
        )
    diagnostics.append(supplemental.get("sites", ""))
    for row in rows(root / "internal_files/stats/mqc/sites/site_summary_mqc.tsv"):
        if "Plus sites" in row and row["Sample"] in runs.values():
            diagnostics.append(
                bars(
                    escape(row["Sample"]) + " · before filtering",
                    [
                        ("Plus strand", int(row["Plus sites"])),
                        ("Minus strand", int(row["Minus sites"])),
                        ("Depth ≥10×", int(row["Sites at least 10x"])),
                    ],
                    int(row["Total Sites"]),
                )
            )
    panels[4] = (
        '<div class="plots">'
        + "".join(diagnostics)
        + "</div>"
        + site_charts(root)
        + panels[4]
    )
    panels[3] = (
        '<p class="note">Sample counts use one R1 or single read per fragment. Deduplication logs count individual reads. Mapping summaries include pairs with only R2 retained.</p>'
        + supplemental.get("mapping", "")
        + panels[3]
    )
    panels[-1] = (
        '<p class="note">Metrics apply to the final genomic BAM. Mapping rates here exclude reads discarded upstream.</p>'
        + '<div class="plots">'
        + supplemental.get("bam", "")
        + "</div>"
        + panels[-1]
    )
    links, content = [], []
    for i, (label, body) in enumerate(zip(labels, panels)):
        key = ["summary", "trim", "unmapped", "mapping", "sites", "rna"][i]
        body = re.sub(
            r'(?<![-\w])(id="|href="#)', lambda m, key=key: m[1] + key + "-", body
        )
        links.append(f'<a href="#{key}">{label}</a>')
        content.append(f'<div class="panel" id="{key}">{body}</div>')
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>LITMUS · Analysis report</title>
<style>{styles}{STYLE}</style></head><body><header><h1><b>LITMUS</b>Conversion analysis</h1>
<div class="meta">Report v{escape(version)} &nbsp; · &nbsp; {stamp}</div></header>
<nav>{"".join(links)}</nav><main>{"".join(content)}</main>{script}{NAV}</body></html>"""
