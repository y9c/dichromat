"""Score one single-sample run. Never use retained alignments as recall truth."""

import csv
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

import pysam


def lengths(bam):
    truth = {}
    total = Counter()
    for line in Path("truth").read_text().splitlines():
        name, n, _span, chrom, *coords = line.split()
        if name in truth or len(coords) != 6:
            raise ValueError(name)
        truth[name] = int(n), chrom, list(map(int, coords))
        total[int(n)] += 1
    hits = defaultdict(dict)
    for r in bam:
        if r.flag & 2308:
            continue
        name = re.sub("_[ACGTN]{6}$", "", r.query_name)
        n, chrom, coords = truth[name]
        j = 3 * int(r.is_read2)
        strand, start, end = coords[j : j + 3]
        if r.is_read1 == r.is_read2 or j in hits[name]:
            raise ValueError(name)
        hits[name][j] = (
            r.reference_name == chrom
            and r.is_reverse == strand
            and abs(r.reference_start - start) <= 2
            and abs(r.reference_end - end) <= 2
        )
    called, correct = Counter(), Counter()
    for name, pair in hits.items():
        n = truth[name][0]
        called[n] += 1
        correct[n] += len(pair) == 2 and all(pair.values())
    with open("lengths.tsv", "w") as f:
        print(
            "nt",
            "total",
            "called",
            "correct",
            "recall_pct",
            "precision_pct",
            sep="\t",
            file=f,
        )
        for n in sorted(total):
            print(
                n,
                total[n],
                called[n],
                correct[n],
                round(correct[n] * 100 / total[n], 3),
                round(correct[n] * 100 / called[n], 3) if called[n] else "NA",
                sep="\t",
                file=f,
            )
    return sum(total.values())


def score():
    stats = Path("internal_files/stats")
    (summary,) = stats.glob("map/*/*.summary")
    (counts,) = stats.glob("count/*.tsv")
    mapping = summary.read_text()
    total = int(re.search(r"Total (?:reads|pairs): (\d+)", mapping)[1])
    missing = int(re.search(r"0 time: (\d+)", mapping)[1])
    with counts.open() as f:
        c = {k: int(v) for k, v in csv.reader(f, delimiter="\t")}
    if (
        total != c["Clean"]
        or not 0 <= missing < total
        or not Path("report.html").stat().st_size
    ):
        raise ValueError("Incomplete run")
    (path,) = Path("genome").glob("*.bam")
    with pysam.AlignmentFile(path) as bam:
        bam.check_index()
        if Path("truth").exists() and lengths(bam) != c["Raw"]:
            raise ValueError("Input and truth counts differ")
    report = Path("report_sites")
    audit = json.loads((report / "filtered.tsv.audit.json").read_text())
    with (report / "filtered.tsv").open() as f:
        sites = sum(1 for _ in f) - 1
    with (report / "filtered.q05.tsv").open() as f:
        calls = sum(1 for _ in f) - 1
    if not 0 <= calls <= sites or (sites, calls) != (
        audit["kept"],
        audit["significant"],
    ):
        raise ValueError(
            "Candidate and significant site counts disagree with the audit"
        )

    print(
        sys.argv[1],
        c["Raw"],
        total,
        total - missing,
        round(100 * (total - missing) / total, 3),
        c.get("Transcript_Passed", 0) + c["Genome_Passed"],
        sites,
        calls,
        sep="\t",
    )


if __name__ == "__main__":
    score()
