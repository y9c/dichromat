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
            if 0 < n < 1000:
                out.append(
                    text(x + 13, y + 15, n, color="white" if t > 0.65 else "#16354a")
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
                text(55 + i * 143, 152, f"{t * i / 2:.1f}"),
            ]
        )
    for s, r, k in sorted(points):
        color = AMBER if r == m else TEAL
        out.append(
            f'<circle cx="{55 + 286 * s / t}" cy="{132 - 114 * r / m}" r="4" opacity=".8" fill="{color}"><title>{escape(k)} · {s:g} s · {r:g} MiB</title></circle>'
        )
    return panel(
        "Job RSS (MiB) × elapsed time (s)",
        "".join(out),
        "Peak RSS in amber · one point per benchmarked job",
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
