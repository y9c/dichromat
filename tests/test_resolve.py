import pysam
from src.resolve import replacements, resolve


def test_exact_pair(tmp_path):
    s = "AGCATTACGGCCATAACGGAGCAATTCAGG"
    fa = tmp_path / "t.fa"
    fa.write_text(f">weak\n{s}\n>strong\nTT{s}\n")
    pysam.faidx(str(fa))
    bam = tmp_path / "t.bam"
    with pysam.AlignmentFile(
        str(bam),
        "wb",
        header={
            "SQ": [{"SN": "weak", "LN": len(s)}, {"SN": "strong", "LN": len(s) + 2}]
        },
    ) as out:
        for i in range(11):
            for j in range(2):
                r = pysam.AlignedSegment(out.header)
                r.query_name = f"r{i}"
                r.flag = 147 if j else 99
                r.reference_id = r.next_reference_id = int(bool(i))
                r.reference_start = 5 * j
                r.next_reference_start = 5 * (1 - j)
                r.mapping_quality = 60 if i else 0
                r.cigarstring = "20M"
                r.template_length = -25 if j else 25
                out.write(r)
    moves = replacements(bam, fa)
    assert len(moves) == 1
    with pysam.AlignmentFile(bam) as f:
        pair = [next(f), next(f)]
        pair[0].mapping_quality = 1
        assert resolve(pair, moves)[0].reference_id == 0
        pair[0].mapping_quality = 0
        a, b = resolve(pair, moves)
        assert (
            a.reference_id
            == b.next_reference_id
            == b.reference_id
            == a.next_reference_id
            == 1
        )
        assert a.reference_start == b.next_reference_start == 2
        assert b.reference_start == a.next_reference_start == 7
        assert a.mapping_quality == 0
