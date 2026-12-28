"""Render the five-library release benchmark without any plotting dependencies."""

import csv
import os
import sys
from pathlib import Path

root = Path(sys.argv[1])
cores = int(sys.argv[2])
version = Path(__file__).resolve().parents[2].joinpath("VERSION").read_text().strip()
version = os.getenv("SIF_TAG", version).removeprefix("v")
ink, muted, teal = "#17354a", "#526f80", "#007e78"
svg = [
    '<svg xmlns="http://www.w3.org/2000/svg" width="1390" height="730" viewBox="0 0 1390 730">',
    '<rect width="1390" height="730" fill="white" rx="16"/>',
]


def label(x, y, s, size=18, color=ink, bold=False, anchor="start"):
    svg.append(
        f'<text x="{x}" y="{y}" font-family="Arial, sans-serif" font-size="{size}" font-weight="{700 if bold else 400}" fill="{color}" text-anchor="{anchor}">{s}</text>'
    )


def shade(rate):
    t = rate**4
    return "#" + "".join(
        f"{round(lo + (hi - lo) * t):02x}"
        for lo, hi in zip((231, 243, 245), (0, 103, 100))
    )


def path(d, color=muted, width=2):
    svg.append(
        f'<path d="{d}" fill="none" stroke="{color}" stroke-width="{width}" stroke-linecap="round" stroke-linejoin="round"/>'
    )


def bar(x, y, width, ratio, color):
    path(f"M{x} {y}h{width}", "#e6edf1", 8)
    if ratio:
        path(f"M{x} {y}h{width * ratio:.2f}", color, 8)


libraries = [
    ("hp", "4mC-AMD-seq", "BS"),
    ("ubs", "m5C-UBS-seq", "BS"),
    ("etam", "m6A-eTAM-seq", "CAM"),
    ("cam", "m6A-CAM-seq", "CAM"),
    ("mixed", "Simulation", "CAM"),
]


def resources(key):
    sample = root / key
    fields = (sample / "stats.tsv").read_text().strip().split("\t")
    if fields[0] != key:
        raise ValueError(f"Wrong statistics for {key}")
    raw_fragments = int(fields[1])
    mates = 2 if key in ("etam", "cam", "mixed") else 1
    seconds, rss = map(float, (sample / "metrics").read_text().split())
    return 1_000_000 * seconds / (raw_fragments * mates), rss


metrics = [resources(k) for k, _, _ in libraries]
max_time, max_mem = map(max, zip(*metrics))
label(30, 47, f"LITMUS   /   v{version}", 28, teal, True)
label(321, 47, "Target mapping by trimmed read length", 29, ink, True)
label(1360, 45, f"FASTQ → HTML    /    {cores} cores", 19, muted, True, "end")
path("M30 68H1360", "#dae6ea", 1)
label(30, 102, "Library", 18, muted, True)
label(30, 129, "Profile · Clean R1", 16, muted)
label(222, 102, "R1 length (nt)", 18, ink, True)
label(583, 102, "Target mapping (%)", 17, muted)
for i, v in enumerate(i / 7 for i in range(8)):
    svg.append(
        f'<rect x="{786 + i * 22}" y="87" width="22" height="16" fill="{shade(v)}"/>'
    )
label(778, 102, "0", 16, muted, False, "end")
label(970, 102, "100", 16, muted)
for i in range(13):
    label(250 + 61 * i, 135, str(20 + 10 * i), 17, muted, True, "middle")
icons = [
    ("s / 1M reads", 1100, "#bc632e", "M0 -9a10 10 0 1 0 .01 0 M0 -5v6l5 2 M-3 -13h6"),
    (
        "Peak RSS",
        1275,
        "#765a9d",
        "M-9 -8h18v16h-18z M-4 -4h8v8h-8z M-5 -11v3 M0 -11v3 M5 -11v3 M-5 8v3 M0 8v3 M5 8v3",
    ),
]
for title, x, color, d in icons:
    svg.append(f'<g transform="translate({x} 98)">')
    path(d, color)
    svg.append("</g>")
    label(x, 134, title, 18, ink, True, "middle")
for j, (key, name, profile) in enumerate(libraries):
    data = root / key
    y = 154 + j * 72
    with (data / "yield.tsv").open() as f:
        rows = list(csv.DictReader(f, delimiter="\t"))

    def count(field, bin_id=None, rows=rows):
        return sum(
            int(r[field])
            for r in rows
            if bin_id is None or int(r["nt"]) // 10 == bin_id
        )

    path(f"M30 {y + 61}H1360", "#edf1f4", 1)
    total = count("clean")
    label(30, y + 24, name, 20, ink, True)
    label(30, y + 49, f"{profile}  ·  {total:,}", 16, muted)
    peak = max(count("clean", b) for b in range(2, 15))
    if sum(count("clean", b) for b in range(2, 15)) != total:
        raise ValueError("Extend plot bins for lengths outside 20–149 nt")
    for i in range(13):
        x = 250 + 61 * i
        n = count("clean", i + 2)
        if not n:
            label(x, y + 25, "–", 18, "#96adb9", False, "middle")
            continue
        target = count("target", i + 2)
        rate = target / n
        h = 16 * n / peak
        svg.append(
            f'<rect x="{x - 29}" y="{y}" width="58" height="36" rx="4" fill="{shade(rate)}"><title>{target:,} / {n:,}</title></rect>'
        )
        label(
            x,
            y + 24,
            f"{rate * 100:.1f}",
            17,
            "white" if rate > 0.844 else ink,
            True,
            "middle",
        )
        svg.append(
            f'<rect x="{x - 23}" y="{y + 54 - h:.2f}" width="46" height="{h:.2f}" fill="#7794b0"/>'
        )
    sec, rss = metrics[j]
    values = [f"{sec:,.1f}", f"{rss / 1024:,.0f} MiB"]
    for i, (_, x, color, _) in enumerate(icons):
        label(x, y + 23, values[i], 19, ink, True, "middle")
        bar(x - 65, y + 42, 130, (sec / max_time, rss / max_mem)[i], color)

with (root / "mixed/lengths.tsv").open() as f:
    truth = list(csv.DictReader(f, delimiter="\t"))
label(30, 533, "Known origin", 18, ink, True)
label(1100, 533, "Overall", 17, muted, True, "middle")
label(1275, 533, "Correct / evaluated", 17, muted, True, "middle")
for row in truth:
    label(
        250 + 61 * (int(row["nt"]) // 10 - 2), 533, row["nt"], 17, muted, True, "middle"
    )
for y, name, field in [(563, "Precision", "called"), (605, "Recall", "total")]:
    label(30, y + 6, name, 19, ink, True)
    correct = sum(int(r["correct"]) for r in truth)
    n = sum(int(r[field]) for r in truth)
    label(1100, y + 6, f"{correct / n:.2%}" if n else "–", 20, ink, True, "middle")
    label(1275, y + 6, f"{correct:,} / {n:,}", 17, muted, False, "middle")
    for r in truth:
        x = 250 + 61 * (int(r["nt"]) // 10 - 2)
        d = int(r[field])
        v = int(r["correct"]) / d if d else 0
        svg.append(
            f'<rect x="{x - 29}" y="{y - 18}" width="58" height="36" rx="4" fill="#e8effb"/>'
        )
        label(x, y + 6, f"{100 * v:.1f}" if d else "–", 17, "#284e85", True, "middle")
label(
    30,
    655,
    "Mapping (%) uses clean R1 in 10 nt bins (20–29, 30–39, …). Blue bars show relative counts within each library.",
    17,
    muted,
)
label(
    30,
    683,
    "Simulation (%) uses original lengths. Both mates must match strand, chromosome and endpoints (±2 nt). Precision uses called pairs, recall uses all pairs.",
    17,
    muted,
)
label(
    30,
    711,
    "Time includes indexing through reporting, normalized to one million raw reads (two per pair). Resource bars scale to each column maximum.",
    17,
    muted,
)
(root / "performance.svg").write_text("\n".join(svg + ["</svg>"]))
