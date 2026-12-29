"""Score a single chr22 replay with the released LITMUS Q05 calls."""

import csv, json, sys
from pathlib import Path

root = Path(sys.argv[1])
mapping = json.loads((root / "LITMUS.mapping.json").read_text())
with (root / "truth.tsv").open() as f:
    truth = {}
    for p, d, m in map(str.split, f):
        if int(p) in truth or not 0 <= int(m) <= int(d):
            raise ValueError(p)
        truth[int(p)] = (int(d), int(m))
with (root / "report_sites/filtered.tsv").open() as f:
    calls = {}
    for r in csv.DictReader(f, delimiter="\t"):
        if r["Chrom"] not in ("22", "chr22") or r["Strand"] not in ("+", "-"):
            raise ValueError(r)
        if r["q_cam"] and float(r["q_cam"]) <= 0.05:
            p = int(r["Pos"]) * (1 if r["Strand"] == "+" else -1)
            d, m = int(r["Depth_cam"]), int(r["Uncon_cam"])
            if p in calls or not 0 <= m <= d or d == 0:
                raise ValueError(r)
            calls[p] = d, m
pos = {p for p, (d, m) in truth.items() if m}
deep = {p for p in pos if truth[p][0] >= 20}
seconds, rss = (root / "metrics").read_text().split()
print(
    "version",
    "inputs",
    "reported",
    "correct",
    "calls",
    "tp",
    "deep",
    "hits",
    "seconds",
    "max_rss_kib",
    sep="\t",
)
print(
    sys.argv[2],
    mapping["inputs"],
    mapping["reported"],
    mapping["correct"],
    len(calls),
    len(calls.keys() & pos),
    len(deep),
    len(calls.keys() & deep),
    seconds,
    rss,
    sep="\t",
)

if len(sys.argv) == 4:
    from bisect import bisect_right
    from collections import Counter

    with open(sys.argv[3], "w") as out:
        print("metric", "depth_min", "pct_min", "correct", "total", sep="\t", file=out)
        for metric, sites, data, hits in [
            ("Precision", calls, calls, pos),
            ("Recall", deep, truth, calls),
        ]:
            depths = [1 if metric == "Precision" else 20, 50, 100, 200]
            levels = [0, 10, 20, 50]
            total, correct = Counter(), Counter()
            for p in sites:
                d, m = data[p]
                key = (
                    bisect_right(depths, d) - 1,
                    bisect_right(levels, 100 * m // d) - 1,
                )
                total[key] += 1
                correct[key] += p in hits
            for i, d in enumerate(depths):
                for j, v in enumerate(levels):
                    print(metric, d, v, correct[i, j], total[i, j], sep="\t", file=out)
