"""Small multiples built from observed QC bins, with no smoothing."""

import csv
import json
import math
from collections import Counter
from html import escape
from itertools import pairwise
from pathlib import Path

if __package__:
    from .diagnostics import cycle_plot, duplication, quality
else:
    from diagnostics import cycle_plot, duplication, quality

COLORS = ["#00796e", "#476cae", "#c06d33", "#85599a", "#7a8537", "#455665"]


def number(x):
    return (
        f"{x / 1000000:.2g}M"
        if x >= 1e6
        else f"{x / 1000:.3g}k"
        if x >= 1000
        else f"{x:.3g}"
    )


def chart(title, series, unit="", ceiling=0, shade=False):
    series = [
        (
            key,
            sorted((x, y) for x, y in values if math.isfinite(x) and math.isfinite(y)),
        )
        for key, values in series
    ]
    series = [(key, values) for key, values in series if values]
    if not series:
        return ""
    lo = min(v[0][0] for _, v in series)
    hi = max(v[-1][0] for _, v in series)
    peak = max(ceiling, max(y for _, v in series for x, y in v))
    right = 334 if shade and len(series) == 1 else 342
    left_edge = 46 if right == 334 else 38

    def pos(x):
        return (
            left_edge + (right - left_edge) * (x - lo) / (hi - lo) if hi > lo else 190
        )

    def height(y):
        return 111 - 96 * y / (peak or 1)

    out = [
        f'<figure><h3>{escape(title)}</h3><svg role="img" aria-label="{escape(title)}" viewBox="0 0 354 138">'
    ]
    for frac in [0, 0.5, 1] if peak else [0]:
        y = 111 - 96 * frac
        out.append(
            f'<path d="M38 {y}H342" stroke="#dce5eb"/><text x="34" y="{y + 3}" text-anchor="end">{number(peak * frac)}</text>'
        )
    if lo != hi:
        out.append(
            f'<text x="38" y="129">{number(lo)}</text><text x="342" y="129" text-anchor="end">{number(hi)}</text>'
        )
    else:
        out.append(f'<text x="190" y="129" text-anchor="middle">{number(lo)}</text>')
    out.append(
        f'<text x="190" y="{129 if lo != hi else 10}" text-anchor="middle">{escape(unit)}</text>'
    )
    legend = []
    hover = {}
    for i, (key, values) in enumerate(series):
        color = COLORS[i % len(COLORS)]
        for x, y in values:
            hover.setdefault(x, []).append(f"{key} {y:,.4g}")
        points = " ".join(f"{pos(x):.1f},{height(y):.1f}" for x, y in values)
        if shade and len(series) == 1 and 1 < len(values) <= 120:
            width = min(
                22,
                0.86 * min(pos(b[0]) - pos(a[0]) for a, b in pairwise(values)),
            )
            for x, y in values:
                out.append(
                    f'<rect x="{pos(x) - width / 2:.1f}" y="{height(y):.1f}" width="{width:.1f}" height="{111 - height(y):.1f}" fill="{color}" opacity=".86"/>'
                )
            legend.append(f'<span style="color:{color}">■ {escape(key)}</span>')
            continue
        if shade:
            out.append(
                f'<polygon points="{pos(values[0][0])},111 {points} {pos(values[-1][0])},111" fill="{color}" opacity=".12"/>'
            )
        if len(values) == 1:
            points = f"{pos(values[0][0])},111 " + points
        out.append(
            f'<polyline points="{points}" stroke="{color}" stroke-width="1.8" fill="none"><title>{escape(key)}</title></polyline>'
        )
        legend.append(f'<span style="color:{color}">━ {escape(key)}</span>')
    if len(hover) <= 512:
        xs = sorted(hover)
        for i, x in enumerate(xs):
            left = (pos(xs[i - 1]) + pos(x)) / 2 if i else 38
            right_edge = (pos(xs[i + 1]) + pos(x)) / 2 if i + 1 < len(xs) else right
            tip = escape(f"{unit} {x:g} · " + " · ".join(hover[x]))
            out.append(
                f'<rect class="slice" x="{left:.2f}" y="12" width="{right_edge - left:.2f}" height="101"><title>{tip}</title></rect>'
            )
    return (
        "".join(out)
        + "</svg><figcaption>"
        + " ".join(legend)
        + "</figcaption></figure>"
    )


def profile(path):
    modules = {}
    key = None
    if path.exists():
        with path.open() as stream:
            for line in stream:
                if line.startswith(">>"):
                    key, _, status = line.strip()[2:].partition("\t")
                    if key != "END_MODULE":
                        modules[key] = (status, [], [])
                elif line.strip() and key in modules:
                    status, header, data = modules[key]
                    if line.startswith("#"):
                        header[:] = line.strip()[1:].split("\t")
                    elif key != "Per tile sequence quality":
                        data.append(line.strip().split("\t"))
    return modules


def values(module, col=1, normalize=False):
    data = []
    for row in module[2]:
        try:
            ends = row[0].split("-")
            x = (float(ends[0]) + float(ends[-1])) / 2
            data.append((x, float(row[col])))
        except (IndexError, ValueError):
            continue
    total = sum(y for _, y in data)
    return [(x, 100 * y / total) for x, y in data] if normalize and total else data


def group(*plots):
    return '<div class="plots">' + "".join(plots) + "</div>" if any(plots) else ""


def read_plots(root, run, kind):
    ends = {}
    for end in ("R1", "R2"):
        modules = profile(
            root / kind / (Path(run).name + "_" + end) / "fastqc_data.txt"
        )
        if modules:
            ends[end] = modules
    if not ends:
        return [], ""
    plots = []
    for name, title, axis, normalize, limit in [
        ("Per base sequence quality", "Mean quality · Phred", "Cycle", False, 42),
        ("Sequence Length Distribution", "Read length · % per bin", "nt", True, 0),
        ("Per sequence GC content", "GC distribution · % of reads", "GC (%)", True, 0),
        (
            "Per sequence quality scores",
            "Read quality · % of reads",
            "Mean Phred",
            True,
            0,
        ),
        ("Per base N content", "N content · %", "Cycle", False, 0),
    ]:
        if name in ("Per base sequence quality", "Sequence Length Distribution"):
            plots.append(
                cycle_plot(
                    title,
                    [(e, m[name]) for e, m in ends.items() if name in m],
                    normalize,
                )
            )
            continue
        plots.append(
            chart(
                title,
                [
                    (e, values(m[name], 1, normalize))
                    for e, m in ends.items()
                    if name in m
                ],
                axis,
                limit,
                normalize,
            )
        )
    coverage = []
    for e, m in ends.items():
        name = "Sequence Length Distribution"
        if name in m:
            # At each lower bin edge, every read in the bin reaches that cycle.
            bins = [
                (int(r[0].split("-")[0]), float(r[1]))
                for r in m[name][2]
                if len(r) > 1 and r[0].split("-")[0].isdigit()
            ]
            total = sum(y for _, y in bins)
            if not total:
                continue
            bins = [(x, 100 * y / total) for x, y in bins]
            cumulative = 0
            curve = []
            for x, y in sorted(bins, reverse=True):
                cumulative += y
                curve.append((x, cumulative))
            coverage.append((e, curve))
    plots.append(chart("Reads reaching cycle · %", coverage, "Cycle", 100))
    status = {}
    for end, mods in ends.items():
        dup = mods.get("Sequence Duplication Levels")
        if dup and len(dup[1]) >= 2:
            col = len(dup[1]) - 1
            bins = [(row[0], row[col]) for row in dup[2] if len(row) > col]
            if bins:
                plots.append(duplication(end, bins))
        if "Per base sequence quality" in mods:
            plots.append(quality(end, mods["Per base sequence quality"]))
        for name, (flag, hdr, data) in mods.items():
            status.setdefault(name, []).append(
                f'<span class="{escape(flag.lower())}" title="{end} {escape(flag)}">{end} {escape(flag)}</span>'
            )
        for name, title in [
            ("Per base sequence content", "Base composition"),
            ("Adapter Content", "Adapter signal"),
        ]:
            if name in mods:
                h = mods[name][1]
                plots.append(
                    chart(
                        end + " · " + title + " (%)",
                        [
                            (tag, values(mods[name], i))
                            for i, tag in enumerate(h[1:], 1)
                        ],
                        "Cycle",
                        100 if name.startswith("Per") else 0,
                    )
                )
    flags = (
        '<div class="flags">'
        + "".join(f"<div>{escape(k)} {' '.join(v)}</div>" for k, v in status.items())
        + "</div>"
    )
    return plots, flags


def fragment(root, sample):
    path = root / "rnaseq" / (sample + ".fragmentSizes.txt")
    if not path.exists():
        return ""
    with path.open() as f:
        series = [
            (int(row["Fragment Size"]), int(row["Count"]))
            for row in csv.DictReader(f, delimiter="\t")
            if int(row["Fragment Size"]) > 0
        ]
    if not series:
        return ""
    counts = dict(series)
    total = sum(counts.values())
    bins = Counter()
    width = max(1, math.ceil(max(counts) / 350))
    running = 0
    median = None
    for x, n in sorted(counts.items()):
        running += n
        if median is None and 2 * running >= total:
            median = x
        bins[(x // width) * width] += n
    if not total:
        return ""
    points = [
        (x, 100 * bins[x] / total) for x in range(min(bins), max(bins) + 1, width)
    ]
    return chart(
        "Insert size · % per bin",
        [(f"Same-exon HQ pairs · median {median} nt", points)],
        f"nt · {width} nt bins",
        shade=True,
    )


def expression(root, sample):
    path = root / "rnaseq" / (sample + ".gene_tpm.tsv")
    if not path.exists():
        return ""
    bins = Counter()
    with path.open() as f:
        for r in csv.DictReader(f, delimiter="\t"):
            try:
                value = float(r["TPM"])
            except (KeyError, ValueError):
                continue
            if value > 0 and math.isfinite(value):
                bins[math.floor(math.log10(value) * 5) / 5] += 1
    return chart(
        "Expression · genes per bin",
        [("Positive TPM", list(bins.items()))],
        "log10 TPM",
        shade=True,
    )


def figures(root, runs):
    qc = root / "internal_files/qc"
    main, trim, unmap, rna = [], [], [], []
    for run, sample in runs.items():
        charts, flags = read_plots(qc, run, "trimmed")
        label = escape(Path(run).name)
        insert = fragment(qc, sample) if run.startswith("PE/") else ""
        if charts:
            main.append((label, group(charts[0], charts[1], insert or charts[2])))
            metadata = json.loads((qc / "trimming" / (run + "_mqc.tsv")).read_text())
            bases = metadata.get("basepair_counts") or {}
            counts = metadata["read_counts"]
            means = []
            for i in (1, 2):
                for key in ("input", "output"):
                    n = bases.get(f"{key}_read{i}")
                    if n is not None and counts.get(key):
                        means.append(f"R{i} {key} {n / counts[key]:.1f} nt")
            trim.append(
                f"<h2>{label} · mean length</h2><small>{' · '.join(means)}</small>"
                + flags
                + group(*charts)
            )
        charts, flags = read_plots(qc, run, "unmapped")
        if charts:
            paired_qc = []
            for end in ("R1", "R2"):
                profiles = [
                    profile(
                        qc / step / (Path(run).name + "_" + end) / "fastqc_data.txt"
                    )
                    for step in ("trimmed", "unmapped")
                ]
                if not all(profiles):
                    continue
                for module, title, axis, normalized in [
                    ("Per base sequence quality", "Mean Phred", "Cycle", False),
                    ("Per sequence GC content", "GC distribution (%)", "GC (%)", True),
                    (
                        "Sequence Length Distribution",
                        "Length distribution (%)",
                        "nt",
                        True,
                    ),
                ]:
                    if all(module in m for m in profiles):
                        if module != "Per sequence GC content":
                            paired_qc.append(
                                cycle_plot(
                                    end + " · " + title,
                                    [
                                        (name, m[module])
                                        for name, m in zip(
                                            ("All trimmed", "Unmapped"), profiles
                                        )
                                    ],
                                    normalized,
                                )
                            )
                            continue
                        paired_qc.append(
                            chart(
                                end + " · " + title,
                                [
                                    (name, values(m[module], 1, normalized))
                                    for name, m in zip(
                                        ("All trimmed", "Unmapped"), profiles
                                    )
                                ],
                                axis,
                                0,
                                normalized,
                            )
                        )
            if paired_qc:
                unmap.append(
                    f"<h2>{label} · All trimmed vs unmapped</h2>" + group(*paired_qc)
                )
            unmap.append(f"<h2>{label}</h2>" + flags + group(*charts))
    for sample in sorted(set(runs.values())):
        plots = group(
            fragment(qc, sample)
            if any(k.startswith("PE/") and v == sample for k, v in runs.items())
            else "",
            expression(qc, sample),
        )
        if plots:
            rna.append(f"<h2>{escape(sample)}</h2>" + plots)
    head = ""
    if main:
        select = (
            '<select aria-label="Run" onchange="this.parentElement.querySelectorAll(\'.runplot\').forEach((el,i)=>el.hidden=i!==this.selectedIndex)">'
            + "".join(f"<option>{k}</option>" for k, _ in main)
            + "</select>"
            if len(main) > 1
            else ""
        )
        head = (
            "<div>"
            + select
            + "".join(
                f'<div class="runplot"{" hidden" if i else ""}>{body}</div>'
                for i, (_, body) in enumerate(main)
            )
            + "</div>"
        )
    return head, "".join(trim), "".join(unmap), "".join(rna)


def site_charts(root):
    plots = []
    for name, title, axis in [
        ("distribution", "Unconverted fraction · site counts", "Fraction"),
        ("depth", "Depth · site counts", "log10 depth"),
    ]:
        path = root / "internal_files/stats/mqc/sites" / ("site_" + name + "_mqc.tsv")
        if path.exists():
            with path.open() as f:
                reader = csv.reader(f, delimiter="\t")
                hdr = next(reader, [])
                streams = [[] for _ in hdr]
                for row in reader:
                    if not row:
                        continue
                    x = float(row[0])
                    if name == "depth":
                        x = math.log10(x) if x > 0 else 0
                    for i, n in enumerate(row[1:], 1):
                        streams[i].append((x, float(n)))
            plots.append(
                chart(title, list(zip(hdr[1:], streams[1:])), axis, shade=True)
            )
    return group(*plots)
