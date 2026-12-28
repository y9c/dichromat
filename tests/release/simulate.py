"""Generate one mixed-length ECLIP6 library and zero-based fragment truth."""

import gzip
import random
import sys
from pathlib import Path

import pysam


def rc(seq):
    return seq.translate(str.maketrans("ACGT", "TGCA"))[::-1]


def simulate(reference):
    rng = random.Random(324091)
    with (
        pysam.FastaFile(reference) as ref,
        gzip.open("R1.fq.gz", "wt") as r1,
        gzip.open("R2.fq.gz", "wt") as r2,
        Path("truth").open("w") as truth,
    ):
        chrom = ref.references[0]
        for i in range(60000):
            n = 30 + i % 10 * 10
            span = (n, n + n // 2, 2 * n + 20)[i // 10 % 3]
            minus = i // 30 % 2
            for _ in range(1000):
                x = rng.randrange(ref.lengths[0] - span + 1)
                seq = ref.fetch(chrom, x, x + span).upper()
                if set(seq) <= set("ACGT"):
                    break
            else:
                raise ValueError("No unambiguous fragment")
            if minus:
                seq = rc(seq)
            seq = "".join(
                "G"
                if b == "A" and rng.random() < 0.96
                else "T"
                if b == "C" and rng.random() < 0.10
                else b
                for b in seq
            )
            name = f"{chrom}_{'-' if minus else '+'}_{x}_{x + span}_{i}"
            coords = []
            for j, f in enumerate((r1, r2)):
                rev = j ^ minus
                start = x + span - n if rev else x
                coords.extend((rev, start, start + n))
                read = rc(seq[-n:]) if j else seq[:n]
                prefix = "".join(rng.choices("ACGT", k=6)) + "T" if j else "AC"
                read = prefix + "".join(
                    rng.choice("ACGT".replace(b, "")) if rng.random() < 0.02 else b
                    for b in read
                )
                print(f"@{name}\n{read}\n+\n{'I' * len(read)}", file=f)
            print(name, n, span, chrom, *coords, file=truth)


if __name__ == "__main__":
    simulate(sys.argv[1])
