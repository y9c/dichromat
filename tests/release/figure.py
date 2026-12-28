"""Render the five-library release benchmark without any plotting dependencies."""

import csv
import sys
from pathlib import Path

root = Path(sys.argv[1])
cores = int(sys.argv[2])
version = Path(__file__).resolve().parents[2].joinpath("VERSION").read_text().strip()
ink, muted, teal = "#17354a", "#526f80", "#007e78"
svg = [
    '<svg xmlns="http://www.w3.org/2000/svg" width="1410" height="573" viewBox="0 0 1410 573">',
    '<rect width="1410" height="573" fill="white" rx="16"/>',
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


label(30, 45, f"LITMUS   /   v{version}", 28, teal, True)
label(330, 45, "Target mapping by trimmed read length", 28, ink, True)
label(1376, 44, "FASTQ to HTML", 18, muted, False, "end")
label(
    30,
    84,
    "Each cell shows the percentage of clean reads mapped to transcripts or genome. Bars show the length distribution within each library.",
    19,
    muted,
)
label(30, 133, "Library", 18, muted, True)
for i in range(13):
    label(250 + 61 * i, 133, f"{20 + 10 * i}", 18, muted, True, "middle")
for x, name in [(1066, "Target"), (1174, "Dedup"), (1270, "Time"), (1364, "MiB")]:
    label(x, 133, name, 17, muted, True, "middle")
for j, (key, name, profile) in enumerate(
    [
        ("hp", "DNA 4mC · A1", "BS"),
        ("ubs", "RNA UBS-seq", "BS"),
        ("etam", "RNA eTAM-seq", "CAM"),
        ("cam", "RNA CAM-seq", "CAM"),
        ("mixed", "Simulation", "CAM"),
    ]
):
    data = root / key
    y = 150 + j * 66
    with (data / "yield.tsv").open() as f:
        rows = list(csv.DictReader(f, delimiter="\t"))

    def count(field, bin_id=None, rows=rows):
        return sum(
            int(r[field])
            for r in rows
            if bin_id is None or int(r["nt"]) // 10 == bin_id
        )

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
    sec, rss = map(float, (data / "metrics").read_text().split())
    for x, value in [
        (1066, f"{count('target') / total:.1%}"),
        (1174, f"{count('retained') / total:.1%}"),
        (1270, f"{sec:.0f} s"),
        (1364, f"{rss / 1024:,.0f}"),
    ]:
        label(x, y + 32, value, 18, ink, x == 1066, "middle")
label(
    30,
    511,
    "10 nt bins start at the labeled length (20 = 20–29 nt). Paired libraries use R1. A dash means no reads in that bin.",
    18,
    muted,
)
label(
    30,
    544,
    f"Dedup = retained target reads / clean reads. Single runs on {cores} cores. Memory is peak RSS. Mapping yield does not establish correctness.",
    18,
    muted,
)
(root / "performance.svg").write_text("\n".join(svg + ["</svg>"]))
