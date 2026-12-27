"""Restore biological strand and motif after counting the complementary target."""
import sys

COMP = bytes.maketrans(b'ACGTRYMKBDHVacgtrymkbdhv', b'TGCAYRKMVHDBtgcayrkmvhdb')


def orient(rows, out):
    out.write(next(rows))
    for row in rows:
        chrom, pos, strand, motif, counts = row.split(b'\t', 4)
        strand = {b'+': b'-', b'-': b'+'}[strand]
        out.write(b'\t'.join((chrom, pos, strand, motif.translate(COMP)[::-1], counts)))


if __name__ == '__main__':
    with open(sys.argv[1], 'rb') as stream:
        orient(stream, sys.stdout.buffer)
