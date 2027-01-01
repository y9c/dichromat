"""Render the release benchmark without any plotting dependencies."""

from html import escape
import csv
import os
import sys
from pathlib import Path

docs = Path(__file__).resolve().parents[2] / "docs"
readme = sys.argv[1:] == ["--readme"]
root = docs / "figures" if readme else Path(sys.argv[1])
cores = 4 if readme else int(sys.argv[2])


def table(path):
    with path.open() as f:
        return list(csv.DictReader(f, delimiter="\t"))


version = Path(__file__).resolve().parents[2].joinpath("VERSION").read_text().strip()
version = os.getenv("SIF_TAG", version).removeprefix("v")
ink, muted, teal = "#17354a", "#526f80", "#007e78"
extra = 72
if readme:
    (replay,) = table(docs / "data/replay.tsv")
    # The archived panel has its own release provenance.
    version = replay["version"]
    sweep = table(docs / "data/replay-lengths.tsv")
    archive = {r["sample"]: r for r in table(docs / "data/benchmark.tsv")}
    lengths = table(docs / "data/by-length.tsv")
    if any(
        r["version"] != version or r["inputs"] != replay["inputs"]
        for r in [replay, *sweep]
    ) or [int(r["nt"]) for r in sweep] != list(range(30, 121, 10)):
        raise ValueError("Incomplete or mismatched chr22 replay")
height = 958 if readme else 765 + extra
svg = [
    f'<svg xmlns="http://www.w3.org/2000/svg" width="1390" height="{height}" viewBox="0 0 1390 {height}">',
    "<title>LITMUS mapping yield, resources and paired-end simulation accuracy</title>",
    ("<desc>Target mapping by length and site detection by depth and fraction.</desc>"
     if readme else "<desc>Target mapping by length, time and memory per library, and simulated pair precision and recall.</desc>"),
    f'<rect width="1390" height="{height}" fill="white" rx="16"/>',
]


def label(x, y, s, size=18, color=ink, bold=False, anchor="start"):
    svg.append(
        f'<text x="{x}" y="{y}" font-family="Arial, sans-serif" font-size="{size}" font-weight="{700 if bold else 400}" fill="{color}" text-anchor="{anchor}">{escape(str(s))}</text>'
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
    ("dna", "5mC-UBS-seq", "BS"),
    ("ubs", "m5C-UBS-seq", "BS"),
    ("etam", "m6A-eTAM-seq", "CAM"),
    ("cam", "m6A-CAM-seq", "CAM"),
    ("mixed", "m6A-Sim" if readme else "Simulation", "CAM"),
]


def paired(key):
    return key in ("dna", "etam", "cam", "mixed")


def resources(key):
    if readme:
        row = replay if key == "mixed" else archive[key]
        return 1_000_000 * float(row["seconds"]) / (
            int(row["inputs" if key == "mixed" else "raw"]) * (2 if paired(key) else 1)
        ), int(row["max_rss_kib"])
    sample = root / key
    fields = (sample / "stats.tsv").read_text().strip().split("\t")
    if fields[0] != key:
        raise ValueError(f"Wrong statistics for {key}")
    raw_fragments = int(fields[1])
    mates = 2 if paired(key) else 1
    seconds, rss = map(float, (sample / "metrics").read_text().split())
    return 1_000_000 * seconds / (raw_fragments * mates), rss


metrics = [resources(k) for k, _, _ in libraries]
max_time, max_mem = map(max, zip(*metrics))
label(30, 47, f"LITMUS   /   v{version}", 28, teal, True)
label(321, 47, "Mapping yield and simulation accuracy", 29, ink, True)
label(1360, 45, f"FASTQ → HTML    /    {cores} cores", 19, muted, True, "end")
path("M30 68H1360", "#dae6ea", 1)
label(30, 102, "Library", 18, muted, True)
label(30, 129, "Type · Profile · Clean R1", 16, muted)
label(222, 102, "R1 length (nt)", 18, ink, True)
label(583, 102, "Target mapping (%)", 17, muted)
for i, v in enumerate(i / 7 for i in range(8)):
    svg.append(
        f'<rect x="{786 + i * 22}" y="87" width="22" height="16" fill="{shade(v)}"/>'
    )
label(778, 102, "0", 16, muted, False, "end")
label(970, 102, "100", 16, muted)
for i in range(13):
    label(
        250 + 61 * i,
        135,
        ("<30" if i == 0 else "≥140" if i == 12 else f"{20 + 10 * i}–{29 + 10 * i}"),
        14,
        muted,
        True,
        "middle",
    )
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
    if readme and key == "mixed":
        rows = table(docs / "data/replay-yield.tsv")
        if sum(int(r["clean"]) for r in rows) != int(replay["inputs"]):
            raise ValueError("Missing fragments")
    elif readme:
        rows = [dict(r, target=r["target_R1"]) for r in lengths if r["sample"] == key]
    else:
        rows = table(data / "yield.tsv")

    def count(field, bin_id=None, rows=rows):
        return sum(
            int(r[field])
            for r in rows
            if bin_id is None or min(14, max(2, int(r["nt"]) // 10)) == bin_id
        )

    path(f"M30 {y + 61}H1360", "#edf1f4", 1)
    total = count("clean")
    label(30, y + 24, name, 19, ink, True)
    svg.append(
        f'<rect x="178" y="{y + 5}" width="32" height="22" rx="5" fill="#e8eff4"/>'
    )
    label(194, y + 21, "PE" if paired(key) else "SE", 14, ink, True, "middle")
    dna = key in ("hp", "dna")
    color = "#765a9d" if dna else teal
    svg.append(f'<g transform="translate(31 {y + 43})">')
    path("M0 -6C9 -6 13 6 22 6", color, 2.2)
    if dna:
        path("M0 6C9 6 13 -6 22 -6 M3 -5V5 M7 -3V3 M15 -3V3 M19 -5V5", color, 1.7)
    else:
        path("M3 -5v6 M8 -3v6 M14 2v-6 M19 5v-6", color, 1.7)
    svg.append("</g>")
    label(60, y + 49, "DNA" if dna else "RNA", 16, color, True)
    label(101, y + 49, f"{profile} · {total:,}", 16, muted)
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
        w = 58 * n / peak
        svg.append(
            f'<rect x="{x - 29}" y="{y}" width="58" height="36" rx="4" fill="{shade(rate)}"><title>{target:,} / {n:,}</title></rect>'
        )
        if n < 500:
            svg.append(
                f'<circle cx="{x + 23}" cy="{y + 6}" r="3" fill="#ed9244" stroke="white"/>'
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
            f'<rect x="{x - 29}" y="{y + 38}" width="{w:.2f}" height="18" fill="#d6e5f6"/>'
        )
        label(x, y + 52, f"{n:,}", 13, muted, False, "middle")
    sec, rss = metrics[j]
    values = [f"{sec:,.1f}", f"{rss / 1024:,.0f} MiB"]
    for i, (_, x, color, _) in enumerate(icons):
        label(x, y + 23, values[i], 19, ink, True, "middle")
        bar(x - 65, y + 42, 130, (sec / max_time, rss / max_mem)[i], color)

if readme:
    from replay_plot import draw

    draw(sweep, replay, table(docs / "data/replay-sites.tsv"), svg, label, path)
else:
    svg.append(f'<g transform="translate(0 {extra})">')
    with (root / "mixed/lengths.tsv").open() as f:
        truth = list(csv.DictReader(f, delimiter="\t"))
    label(30, 531, "Known origin", 22, ink, True)
    label(222, 531, "Original length per mate (nt)", 17, muted, True)
    label(1000, 531, "Both mates correct (%)", 17, muted, True, "end")
    label(1070, 531, "All lengths", 18, ink, True)
    path("M1030 518V698", "#dae6ea", 1)
    minimum = min(100 * int(r["correct"]) / int(r["total"]) for r in truth)
    low = max(0, min(92, int((minimum - 1) // 4) * 4))
    scale = 100 / (100 - low)
    for tick in range(low, 101, (100 - low) // 4):
        y = 666 - (tick - low) * scale
        path(f"M222 {y}H1008", "#dfe9ed", 1)
        label(203, y + 5, tick, 15, muted, False, "end")
    for i, r in enumerate(truth):
        label(
            250 + 729 * i / max(1, len(truth) - 1),
            699,
            r["nt"],
            16,
            muted,
            True,
            "middle",
        )
    correct = sum(int(r["correct"]) for r in truth)
    for j, (name, field, color, denom) in enumerate(
        [
            ("Precision", "called", "#007e78", "called"),
            ("Recall", "total", "#765a9d", "input"),
        ]
    ):
        y = 587 + 66 * j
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
            b = 666 - (v - low) * scale
            if prev:
                path(f"M{prev}L{x} {b}", color, 3)
            prev = f"{x} {b}"
            svg.append(
                f'<circle cx="{x}" cy="{b}" r="5" fill="{color}" stroke="white" stroke-width="1.5"/>'
            )
            # Keep labels on opposite sides even when precision equals recall.
            label(x, b + (20 if j else -11), f"{v:.1f}", 16, color, True, "middle")
    path("M30 712H1360", "#dae6ea", 1)
    label(
        30,
        734,
        "Cells show target mapping (%) above clean R1 counts by trimmed length. Bars scale to each row’s peak count.",
        16,
        muted,
    )
    svg.append('<circle cx="1060" cy="729" r="4" fill="#ed9244"/>')
    label(1074, 734, "Fewer than 500 reads", 16, muted)
    label(
        30,
        755,
        "Simulation requires both mates on the correct reference and strand, with endpoints within 2 nt. Time uses raw reads (two per pair), including indexing.",
        16,
        muted,
    )
    svg.append("</g>")
(root / "performance.svg").write_text("\n".join(svg + ["</svg>"]))
