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
    calls = set()
    for r in csv.DictReader(f, delimiter="\t"):
        if r["Chrom"] not in ("22", "chr22") or r["Strand"] not in ("+", "-"):
            raise ValueError(r)
        if r["q_cam"] and float(r["q_cam"]) <= 0.05:
            calls.add(int(r["Pos"]) * (1 if r["Strand"] == "+" else -1))
pos = {p for p, (d, m) in truth.items() if m}
deep = {p for p in pos if truth[p][0] >= 20}
print(
    "version", "inputs", "reported", "correct", "calls", "tp", "deep", "hits", sep="\t"
)
print(
    sys.argv[2],
    mapping["inputs"],
    mapping["reported"],
    mapping["correct"],
    len(calls),
    len(calls & pos),
    len(deep),
    len(calls & deep),
    sep="\t",
)
