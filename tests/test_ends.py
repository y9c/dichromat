from .check_ends import count
import pysam


def test_reverse_library_cycles(tmp_path):
    ref = str(tmp_path / "ref.fa")
    bam = str(tmp_path / "pairs.bam")
    (tmp_path / "ref.fa").write_text(">chr\n" + "AC" * 10 + "\n")
    pysam.faidx(ref)
    with pysam.AlignmentFile(bam, "wb", reference_names=["chr"], reference_lengths=[20]) as out:
        for flag in (83, 163):
            h = pysam.AlignedSegment()
            h.query_name, h.flag = "pair", flag
            h.reference_id, h.reference_start = 0, 0
            h.cigarstring, h.query_sequence = "20M", "TT" + "GT" * 9
            out.write(h)
    totals, errors = count(bam, ref, "R")
    assert sum(totals.values()) == 32
    assert +errors == {(1, -1): 1, (2, 0): 1}
