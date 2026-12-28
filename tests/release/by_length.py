"""Single-run R1 yields by trimmed length. Include all clean R1s in denominators."""

from collections import Counter
from pathlib import Path

import pysam


def by_length():
    root = Path("internal_files")
    (qc,) = root.glob("qc/trimmed/*_R1/fastqc_data.txt")
    rows = (
        qc.read_text()
        .split(">>Sequence Length Distribution")[1]
        .split(">>END_MODULE")[0]
    )
    clean = Counter()
    for row in rows.splitlines():
        if row[:1].isdigit():
            length, count = row.split()
            clean[int(length)] += int(float(count))
    mapped, target, retained = Counter(), Counter(), Counter()
    diagnostics = Counter()
    for folder, dedup in [("bam/per_run", False), ("bam", True)]:
        for path in (root / folder).glob("*.bam"):
            site = path.name.split(".")[-2] in ("transcript", "genome")
            if dedup and not site:
                continue
            with pysam.AlignmentFile(path) as bam:
                for read in bam:
                    if read.flag & (4 | 128 | 256 | 2048):
                        continue
                    n = read.infer_read_length()
                    if not dedup:
                        mapped[n] += 1
                    if site and not dedup:
                        # Per-end NS excludes expected conversion events. Never use
                        # NM as a fallback because it also includes clipping/indels.
                        ns = read.get_tag("NS") if read.has_tag("NS") else -1
                        clip = sum(
                            size for op, size in read.cigartuples or () if op == 4
                        )
                        diagnostics[n, ns, read.mapping_quality, clip] += 1
                    if site:
                        (retained if dedup else target)[n] += 1
    with open("yield.tsv", "w") as f:
        print("nt", "clean", "mapped", "target", "retained", sep="\t", file=f)
        for n in sorted(clean.keys() | mapped.keys() | retained.keys()):
            if not 0 <= retained[n] <= target[n] <= mapped[n] <= clean[n]:
                raise ValueError((n, clean[n], mapped[n], target[n], retained[n]))
            if clean[n]:
                print(n, clean[n], mapped[n], target[n], retained[n], sep="\t", file=f)
    with open("alignment.tsv", "w") as f:
        print("nt", "NS", "MAPQ", "soft_clip_nt", "count", sep="\t", file=f)
        for group, num in sorted(diagnostics.items()):
            print(*group, num, sep="\t", file=f)
    return sum(clean.values())


if __name__ == "__main__":
    print(by_length())
