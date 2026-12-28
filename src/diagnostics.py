"""Bounded, offline graphics for each step of the analysis."""

import math
from html import escape

TEAL = "#00796e"
BLUE = "#476cae"
AMBER = "#b76128"


def panel(title, graphic, note):
    return (
        f'<figure class="diagnostic"><h3>{escape(title)}</h3>'
        f'<svg viewBox="0 0 360 160" role="img" aria-label="{escape(title)}">'
        f"{graphic}</svg><figcaption>{escape(note)}</figcaption></figure>"
    )


def text(x, y, label, anchor="middle", color="#435b71"):
    return f'<text x="{x}" y="{y}" text-anchor="{anchor}" style="fill:{color}">{escape(str(label))}</text>'


def quality(end, module):
    # FastQC positions are often ranges. Keep the observed bin boundaries.
    bins = []
    for row in module[2]:
        try:
            lo, *rest = map(int, row[0].split("-"))
            median, q1, q3, p10, p90 = map(float, row[2:7])
        except (ValueError, IndexError):
            continue
        if not all(map(math.isfinite, (median, q1, q3, p10, p90))):
            continue
        bins.append((lo, rest[-1] if rest else lo, median, q1, q3, p10, p90))
    if not bins:
        return ""
    peak = max(42, max(row[-1] for row in bins))
    scale = 314 / max(1, bins[-1][1])

    def y(q):
        return 133 - 120 * q / peak

    items = []
    for q in (0, 10, 20, 30, 40):
        items.append(
            f'<path d="M32 {y(q)}h314" stroke="#dce5eb"/>'
            + text(26, y(q) + 4, q, "end")
        )
    for lo, hi, median, q1, q3, p10, p90 in bins:
        x, w = 32 + (lo - 1) * scale, (hi - lo + 1) * scale
        tip = f"Cycles {lo}–{hi} · P10 {p10:g} · Q1 {q1:g} · Median {median:g} · Q3 {q3:g} · P90 {p90:g}"
        items.append(
            f'<g><title>{tip}</title><rect x="{x}" width="{w}" y="10" height="124" fill="transparent"/>'
        )
        for a, b, c in ((p10, p90, "#dceeed"), (q1, q3, "#87ccc1")):
            items.append(
                f'<rect x="{x}" width="{w}" y="{y(b)}" height="{max(0, y(a) - y(b))}" fill="{c}"/>'
            )
        items.append(
            f'<path d="M{x} {y(median)}h{w}" stroke="{TEAL}" stroke-width="2"/></g>'
        )
    items.extend(
        [text(32, 151, 1), text(190, 151, "Cycle"), text(346, 151, bins[-1][1])]
    )
    return panel(
        end + " · Quality spread (Phred)",
        "".join(items),
        "Median line · inner 25–75% · outer 10–90%",
    )


def evidence_grid(grid):
    if not grid:
        return ""
    out = []
    peak = max(grid.values())
    for j, label in enumerate(["<20", "20–49", "50–99", "100–499", "≥500"]):
        out.append(text(58, 23 + 24 * j, label, "end"))
        for i in range(10):
            n = grid.get((j, i), 0)
            x, y = 65 + i * 28, 8 + 24 * j
            t = math.log1p(n) / math.log1p(peak)
            fill = f"rgb({round(239 - 238 * t)},{round(246 - 133 * t)},{round(246 - 144 * t)})"
            tip = f"{label}× · {i * 10}–{i * 10 + 10}% · {n:,} sites"
            out.append(
                f'<g><title>{escape(tip)}</title><rect x="{x}" y="{y}" width="26" height="22" rx="2" fill="{fill}"/>'
            )
            if n:
                compact = (
                    str(n)
                    if n < 1000
                    else (f"{n / 1000:.1f}k" if n < 9950 else f"{round(n / 1000)}k")
                )
                out.append(
                    text(
                        x + 13,
                        y + 15,
                        compact,
                        color="white" if t > 0.65 else "#16354a",
                    )
                )
            out.append("</g>")
    for i in range(0, 11, 2):
        out.append(text(65 + i * 28, 142, f"{10 * i}"))
    out.append(text(205, 157, "Unconverted / depth (%)"))
    return panel(
        "Candidate depth × unconverted fraction",
        "".join(out),
        "Pooled depth · log colour scale · zero-depth loci excluded",
    )


def composition(name, counts):
    raw = counts.get("Raw", 0)
    if not raw or "Clean" not in counts:
        return ""
    target = sum(counts.get(k + "_Passed", 0) for k in ("Transcript", "Genome"))
    kept = sum(counts.get(k + "_Dedup", 0) for k in ("Transcript", "Genome"))
    mask = counts.get("Masking_Passed", 0)
    contam = counts.get("Contamination_Passed", 0)
    values = [
        kept,
        target - kept,
        mask,
        contam,
        counts["Clean"] - target - mask - contam,
        raw - counts["Clean"],
    ]
    if min(values) < 0:
        return (
            '<p class="note warn">'
            + escape(name)
            + " · Inconsistent stage counts. Review raw counts below.</p>"
        )
    out = []
    x = 4
    for i, (label, n, c) in enumerate(
        zip(
            [
                "Target after dedup",
                "Target duplicates",
                "Masked",
                "Contamination",
                "No R1 or SE assignment",
                "Removed by trimming",
            ],
            values,
            [TEAL, BLUE, "#865c99", "#ba7724", "#708897", "#cbd9df"],
        )
    ):
        y = 49 + 20 * i
        width = 352 * n / raw
        out.append(
            f'<rect x="{x}" y="7" width="{width}" height="22" fill="{c}"><title>{label} · {n:,}</title></rect>'
        )
        out.append(f'<rect x="5" y="{y - 9}" width="9" height="9" fill="{c}"/>')
        out.extend(
            [
                text(21, y, label, "start"),
                text(272, y, f"{n:,}", "end"),
                text(354, y, f"{n / raw:.2%}", "end"),
            ]
        )
        x += width
    return panel(
        name + " · Fragment outcomes",
        "".join(out),
        "One R1 or single read per raw fragment",
    )


def footprint(stages):
    points = []
    for seconds, key, rss in stages:
        try:
            mem = float(rss)
        except ValueError:
            continue
        if seconds >= 0 and mem >= 0 and math.isfinite(mem):
            points.append((seconds, mem, key))
    if not points:
        return ""
    t = max(p[0] for p in points) or 1
    m = max(p[1] for p in points) or 1
    out = []
    for i in range(3):
        y = 132 - 57 * i
        out.extend(
            [
                text(51, y + 4, f"{m * i / 2:,.0f}", "end"),
                f'<path d="M55 {y}H342" stroke="#dce5eb"/>',
                text(55 + i * 143, 152, f"{math.expm1(math.log1p(t) * i / 2):.1f}"),
            ]
        )
    for s, r, k in sorted(points):
        color = AMBER if r == m else TEAL
        out.append(
            f'<circle cx="{55 + 286 * math.log1p(s) / math.log1p(t)}" cy="{132 - 114 * r / m}" r="4" opacity=".8" fill="{color}"><title>{escape(k)} · {s:g} s · {r:g} MiB</title></circle>'
        )
    return panel(
        "Job RSS (MiB) × elapsed time (s)",
        "".join(out),
        "Time axis log(1 + seconds) · peak RSS in amber",
    )


def duplication(end, bins):
    """Use the FastQC total-sequence column, retaining categorical tail bins."""
    out = []
    for i, (label, value) in enumerate(bins):
        try:
            v = float(value)
        except ValueError:
            continue
        if not math.isfinite(v) or v < 0:
            continue
        w = 312 / len(bins)
        x = 32 + w * i
        y = 130 - 1.15 * v
        out.append(
            f'<rect x="{x}" y="{y}" width="{w * 0.87}" height="{max(0, 130 - y)}" fill="{TEAL if i == 0 else BLUE}"><title>{escape(label)} copies · {v:.3g}%</title></rect>'
        )
        if i in (0, len(bins) // 3, 2 * len(bins) // 3, len(bins) - 1):
            out.append(text(x + w * 0.44, 147, label))
    if not out:
        return ""
    for v in (0, 50, 100):
        y = 130 - 1.15 * v
        out.insert(
            0, f'<path d="M32 {y}h312" stroke="#dce5eb"/>' + text(28, y + 4, v, "end")
        )
    return panel(
        end + " · Sequence duplication (%)",
        "".join(out),
        "Copies per sequence · before alignment-based deduplication",
    )


def retention(counts):
    """Show cumulative fragment retention at observed processing stages."""
    if not counts[0]:
        return ""
    out = []
    pts = []
    for tick in (0, 50, 100):
        y = 122 - tick * 0.92
        out.append(f'<path d="M30 {y}H334" stroke="#dfebf0"/>')
    for i, (label, n) in enumerate(
        zip(("Input", "Trimmed", "Mapped", "Target", "Dedup"), counts)
    ):
        x = 32 + i * 74
        y = 122 - 92 * n / counts[0]
        pts.append(f"{x},{y:.2f}")
        out.append(
            f'<g><title>{label} · {n:,} / {counts[0]:,}</title><circle cx="{x}" cy="{y}" r="5" stroke="white" stroke-width="2" fill="{TEAL}"/>'
        )
        out.append(
            text(x, y - 11, f"{n / counts[0]:.1%}") + text(x, 144, label) + "</g>"
        )
    path = " ".join(pts)
    out.insert(
        0,
        f'<polygon points="32,122 {path} 328,122" fill="#e0f3ef"/><polyline points="{path}" fill="none" stroke="{TEAL}" stroke-width="2"/>',
    )
    return panel(
        "Retention through the pipeline",
        "".join(out),
        "Fraction of raw input · one count per fragment",
    )


def assignment(layers, clean, mapped):
    if not clean:
        return ""
    portions = list(layers.most_common())
    if sum(layers.values()) != mapped:
        portions = [("Mapped", mapped)]
    if len(portions) > 4:
        portions = portions[:3] + [("Other layers", sum(n for _, n in portions[3:]))]
    portions.append(("Unmapped", clean - mapped))
    out = [text(78, 78, f"{mapped / clean:.2%}", color=TEAL), text(78, 95, "mapped")]
    offset = 0
    for i, (name, count) in enumerate(portions):
        pct = 100 * count / clean
        color = "#c9d7df" if name == "Unmapped" else (TEAL, BLUE, "#916ab0", AMBER)[i]
        y = 84 + (i - (len(portions) - 1) / 2) * 25
        out.append(f"<g><title>{escape(name)} · {count:,} / {clean:,}</title>")
        if count:
            out.append(
                f'<circle cx="78" cy="79" r="54" transform="rotate(-90 78 79)" stroke="{color}" stroke-width="18" fill="none" pathLength="100" stroke-dasharray="{pct} {100 - pct}" stroke-dashoffset="{-offset}"/>'
            )
        out.append(f'<circle cx="166" cy="{y - 4}" fill="{color}" r="4"/>')
        out.extend(
            [
                text(178, y, name if len(name) < 19 else name[:16] + "…", "start"),
                text(353, y, f"{pct:.1f}%", "end"),
                "</g>",
            ]
        )
        offset += pct
    return panel(
        "Layer assignment",
        "".join(out),
        f"{clean:,} trimmed inputs · including mask layers",
    )


def flanks(motifs):
    valid = [
        (k, v)
        for k, v in motifs.items()
        if len(k) == 3 and all(b in "ACGTU" for b in k)
    ]
    if not valid:
        return ""
    # Keep the observed alphabet; some workflows use U in all motif labels.
    letters = "ACG" + ("U" if any("U" in k for k, _ in valid) else "T")
    out = []
    total = sum(v for _, v in valid)
    for i, ch in enumerate(letters):
        out.extend([text(105 + 60 * i, 15, ch), text(56, 42 + 31 * i, ch)])
        for j, ch2 in enumerate(letters):
            n = sum(v for k, v in valid if k[0] == ch and k[2] == ch2)
            x, y = 105 + 60 * j, 38 + 31 * i
            out.append(
                f'<g><title>{ch}·{ch2} · {n:,} loci</title><circle cx="{x}" cy="{y}" r="{max(1, 14 * math.sqrt(n / total)):.2f}" fill="{BLUE if n else "#d6e2eb"}"/>'
            )
            out.append(
                text(
                    x + 17,
                    y + 4,
                    ("<1%" if 0 < n < total * 0.005 else f"{100 * n / total:.0f}%"),
                    "start",
                )
                + "</g>"
            )
    return panel(
        "Flanking bases · candidate motifs",
        "".join(out),
        f"Rows −1 · columns +1 · area ∝ share of {total:,} triplets",
    )


def depth_curve(depths):
    if not depths:
        return ""
    # Empirical survival function, exact at the displayed thresholds.
    xx = [1, 5, 10, 20, 50, 100, 200, 500, 1000]
    n = sum(depths.values())
    out = []
    for t in (0, 50, 100):
        y = 134 - t * 1.15
        out.extend(
            [text(32, y + 4, t, "end"), f'<path stroke="#d6e4eb" d="M38 {y}H340"/>']
        )
    pts = []
    for t in xx:
        k = sum(v for d, v in depths.items() if d >= t)
        x, y = 40 + 99 * math.log10(t), 134 - 115 * k / n
        pts.append(f"{x:.1f},{y:.1f}")
        out.append(
            f'<circle cx="{x}" cy="{y}" r="4" fill="{BLUE}"><title>≥{t}× · {k:,} / {n:,} ({k / n:.2%})</title></circle>'
        )
        if t not in (5, 50, 500):
            out.append(text(x, 151, t))
    out.insert(
        0,
        f'<polyline points="{" ".join(pts)}" stroke="{BLUE}" stroke-width="2" fill="none"/>',
    )
    return panel(
        "Candidates reaching depth (%)",
        "".join(out),
        "Minimum pooled depth (×) · log scale",
    )


def cycle_plot(title, series, length=False):
    """Draw observations over the actual FastQC intervals, including grouped cycles."""
    traces = []
    for name, module in series:
        bins = []
        for row in module[2]:
            try:
                lo, *end = map(int, row[0].split("-"))
                hi = end[-1] if end else lo
                value = float(row[1])
            except (ValueError, IndexError):
                continue
            if hi >= lo and math.isfinite(value):
                bins.append((lo, hi, value))
        if length:
            total = sum(x[2] for x in bins)
            if not total:
                continue
            bins = [(a, b, 100 * v / total) for a, b, v in bins]
        if bins:
            traces.append((name, sorted(bins)))
    if not traces:
        return ""
    lo = min(v[0][0] for _, v in traces)
    hi = max(v[-1][1] for _, v in traces)
    peak = max(c for _, v in traces for a, b, c in v)
    floor = (
        0
        if length
        else max(
            0, min(20, 5 * math.floor(min(c for _, v in traces for a, b, c in v) / 5))
        )
    )
    if length:
        step = 10 ** math.floor(math.log10(peak or 1))
        top = min(100, step * math.ceil(peak / step)) or 1
    else:
        top = max(42, math.ceil(peak))

    def x(n):
        return 40 + 300 * (n - lo + 0.5) / (hi - lo + 1)

    def y(v):
        return 127 - 111 * (v - floor) / (top - floor)

    out = []
    for t in (0, top / 2, top) if length else sorted({floor, 20, 30, 40}):
        out.append(
            f'<path d="M40 {y(t)}H340" stroke="#dce5eb"/>'
            + text(35, y(t) + 4, f"{t:g}", "end")
        )
    ranges = sorted({(a, b) for _, v in traces for a, b, _ in v})
    if len(ranges) <= 5 and all(
        left[1] < right[0] for left, right in zip(ranges, ranges[1:])
    ):
        for a, b in ranges:
            out.append(text(x((a + b) / 2), 142, str(a) if a == b else f"{a}–{b}"))
    else:
        for n in sorted({round(lo + i * (hi - lo) / 4) for i in range(5)}):
            out.append(text(x(n), 142, n))
    out.append(text(190, 158, "Length (nt)" if length else "Sequencing cycle"))
    tips = {}
    for j, (label, bins) in enumerate(traces):
        color = (TEAL, BLUE)[j % 2]
        prev = None
        for a, b, v in bins:
            start, end = x(a - 0.5), x(b + 0.5)
            tips.setdefault((a, b), []).append(
                f"{label} {v:.2f}" + ("%" if length else "")
            )
            if length and len(ranges) <= 5 and a == b:
                cx = x(a) + (j - (len(traces) - 1) / 2) * 11
                out.append(
                    f'<path d="M{cx} 127V{y(v)}" stroke="{color}" stroke-width="2"/><circle cx="{cx}" cy="{y(v)}" r="4" fill="{color}"/>'
                )
                if len(traces) == 1:
                    out.append(text(cx, y(v) - 7, f"{v:.1f}%"))
            else:
                path = f"M{start:.2f} {y(v):.2f}H{end:.2f}"
                if prev is not None and prev[0] + 1 == a:
                    path = f"M{start:.2f} {y(prev[1]):.2f}V{y(v):.2f}H{end:.2f}"
                out.append(
                    f'<path d="{path}" stroke="{color}" stroke-width="1.6" fill="none"/>'
                )
            prev = b, v
    for (a, b), data in tips.items():
        caption = str(a) if a == b else f"{a}–{b}"
        tip = escape(
            ("Length " if length else "Cycle ") + caption + " · " + " · ".join(data)
        )
        out.append(
            f'<rect class="slice" x="{x(a - 0.5):.2f}" width="{x(b + 0.5) - x(a - 0.5):.2f}" y="10" height="118"><title>{tip}</title></rect>'
        )
    legend = "".join(
        f'<span style="color:{(TEAL, BLUE)[j % 2]}">━ {escape(name)}</span>'
        for j, (name, _) in enumerate(traces)
    )
    return panel(title, "".join(out), "").replace(
        "<figcaption></figcaption>", f"<figcaption>{legend}</figcaption>"
    )
