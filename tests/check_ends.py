"""Profile unexpected substitutions by cycle in a projected A-to-G/C-to-T BAM."""
from collections import Counter
import sys

import pysam


def count(bam, reference, library):
    if library not in ("F", "R"):
        raise ValueError("Expected F or R library")
    totals, errors = Counter(), Counter()
    with pysam.FastaFile(reference) as fasta, pysam.AlignmentFile(bam) as reads:
        chrom, start, window = None, 0, ""
        for h in reads:
            if h.is_unmapped or h.is_secondary or h.is_supplementary:
                continue
            if h.is_read1 == h.is_read2:
                raise ValueError("Expected paired reads")
            reverse = h.is_reverse ^ h.is_read2 ^ (library == "R")
            allowed = ("TC", "GA") if reverse else ("AG", "CT")
            seq = h.query_sequence.upper()
            if len(seq) < 16:
                continue
            for q, r in h.get_aligned_pairs(matches_only=True):
                i = len(seq) - 1 - q if h.is_reverse else q
                if 8 <= i < len(seq) - 8:
                    continue
                key = 1 + h.is_read2, i if i < 8 else i - len(seq)
                if chrom != h.reference_id or not start <= r < start + len(window):
                    chrom, start = h.reference_id, r
                    window = fasta.fetch(h.reference_name, r, r + 65536).upper()
                base = window[r - start]
                if not base or base not in "ACGT" or seq[q] not in "ACGT":
                    continue
                totals[key] += 1
                errors[key] += base != seq[q] and base + seq[q] not in allowed
    return totals, errors


if __name__ == "__main__":
    totals, errors = count(*sys.argv[1:])
    print("mate", "cycle", "aligned", "unexpected", sep="\t")
    for key in sorted(totals):
        print(*key, totals[key], errors[key], sep="\t")
