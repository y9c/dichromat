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
    '<svg xmlns="http://www.w3.org/2000/svg" width="1390" height="632" viewBox="0 0 1390 632">',
    '<rect width="1390" height="632" fill="white" rx="16"/>',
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
label(30, 32, f"LITMUS   /   v{version}", 28, teal, True)
label(321, 32, "Mapping yield and simulation accuracy", 29, ink, True)
label(1360, 31, f"FASTQ → HTML    /    {cores} cores", 19, muted, True, "end")
path("M30 45H1360", "#dae6ea", 1)
label(30, 69, "Library", 18, muted, True)
label(30, 92, "Profile · Clean R1", 16, muted)
label(222, 69, "R1 length (nt)", 18, ink, True)
label(583, 69, "Target mapping (%)", 17, muted)
for i, v in enumerate(i / 7 for i in range(8)):
    svg.append(
        f'<rect x="{786 + i * 22}" y="55" width="22" height="16" fill="{shade(v)}"/>'
    )
label(778, 69, "0", 16, muted, False, "end")
label(970, 69, "100", 16, muted)
for i in range(13):
    label(250 + 61 * i, 92, f"{20 + 10 * i}–{29 + 10 * i}", 14, muted, True, "middle")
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
    svg.append(f'<g transform="translate({x} 64)">')
    path(d, color)
    svg.append("</g>")
    label(x, 92, title, 18, ink, True, "middle")
for j, (key, name, profile) in enumerate(libraries):
    data = root / key
    y = 102 + j * 55
    with (data / "yield.tsv").open() as f:
        rows = list(csv.DictReader(f, delimiter="\t"))

    def count(field, bin_id=None, rows=rows):
        return sum(
            int(r[field])
            for r in rows
            if bin_id is None or int(r["nt"]) // 10 == bin_id
        )

    path(f"M30 {y + 50}H1360", "#edf1f4", 1)
    total = count("clean")
    label(30, y + 20, name, 20, ink, True)
    label(30, y + 42, f"{profile}  ·  {total:,}", 16, muted)
    peak = max(count("clean", b) for b in range(2, 15))
    if sum(count("clean", b) for b in range(2, 15)) != total:
        raise ValueError("Extend plot bins for lengths outside 20–149 nt")
    for i in range(13):
        x = 250 + 61 * i
        n = count("clean", i + 2)
        if not n:
            label(x, y + 20, "–", 18, "#96adb9", False, "middle")
            continue
        target = count("target", i + 2)
        rate = target / n
        w = 58 * n / peak
        svg.append(
            f'<rect x="{x - 29}" y="{y}" width="58" height="28" rx="4" fill="{shade(rate)}"><title>{target:,} / {n:,}</title></rect>'
        )
        if n < 500:
            svg.append(
                f'<circle cx="{x + 23}" cy="{y + 6}" r="3" fill="#ed9244" stroke="white"/>'
            )
        label(
            x,
            y + 20,
            f"{rate * 100:.1f}",
            17,
            "white" if rate > 0.844 else ink,
            True,
            "middle",
        )
        svg.append(
            f'<rect x="{x - 29}" y="{y + 30}" width="{w:.2f}" height="18" fill="#d6e5f6"/>'
        )
        label(x, y + 44, f"{n:,}", 13, muted, False, "middle")
    sec, rss = metrics[j]
    values = [f"{sec:,.1f}", f"{rss / 1024:,.0f} MiB"]
    for i, (_, x, color, _) in enumerate(icons):
        label(x, y + 19, values[i], 19, ink, True, "middle")
        bar(x - 65, y + 36, 130, (sec / max_time, rss / max_mem)[i], color)

with (root / "mixed/lengths.tsv").open() as f:
    truth = list(csv.DictReader(f, delimiter="\t"))
label(30, 398, "Known origin", 22, ink, True)
label(222, 398, "Original length per mate (nt)", 17, muted, True)
label(1000, 398, "Both mates correct (%)", 17, muted, True, "end")
label(1070, 398, "All lengths", 18, ink, True)
path("M1030 385V565", "#dae6ea", 1)
low = min(80, min(100 * int(r["correct"]) // int(r["total"]) for r in truth) // 20 * 20)
scale = 100 / (100 - low)
for tick in range(low, 101, (100 - low) // 4):
    y = 533 - (tick - low) * scale
    path(f"M222 {y}H1008", "#dfe9ed", 1)
    label(203, y + 5, tick, 15, muted, False, "end")
for i, r in enumerate(truth):
    label(
        250 + 729 * i / max(1, len(truth) - 1), 566, r["nt"], 16, muted, True, "middle"
    )
correct = sum(int(r["correct"]) for r in truth)
for j, (name, field, color, denom) in enumerate(
    [
        ("Precision", "called", "#3056aa", "called"),
        ("Recall", "total", "#b14f22", "input"),
    ]
):
    y = 454 + 66 * j
    path(f"M30 {y}h26", color, 3)
    label(66, y + 6, name, 19, color, True)
    n = sum(int(r[field]) for r in truth)
    label(1070, y - 12, name, 18, color, True)
    label(1355, y - 12, f"{correct / n:.2%}" if n else "–", 25, color, True, "end")
    label(1070, y + 13, f"{correct:,} / {n:,} {denom} pairs", 17, muted)
    prev = None
    for i, r in enumerate(truth):
        d = int(r[field])
        if not d:
            prev = None
            continue
        v = int(r["correct"]) * 100 / d
        x = 250 + 729 * i / max(1, len(truth) - 1)
        b = 533 - (v - low) * scale
        if prev:
            path(f"M{prev}L{x} {b}", color, 3)
        prev = f"{x} {b}"
        svg.append(
            f'<circle cx="{x}" cy="{b}" r="5" fill="{color}" stroke="white" stroke-width="1.5"/>'
        )
        label(x, b + (19 if j else -10), f"{v:.1f}", 16, color, True, "middle")
path("M30 579H1360", "#dae6ea", 1)
label(
    30,
    601,
    "Cells show target mapping (%) above clean R1 counts by trimmed length. Bars scale to each row’s peak count.",
    16,
    muted,
)
svg.append('<circle cx="1060" cy="596" r="4" fill="#ed9244"/>')
label(1074, 601, "Fewer than 500 reads", 16, muted)
label(
    30,
    622,
    "Simulation requires both mates on the correct reference and strand, with endpoints within 2 nt. Time uses raw reads (two per pair), including indexing.",
    16,
    muted,
)
(root / "performance.svg").write_text("\n".join(svg + ["</svg>"]))
