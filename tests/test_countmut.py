"""Count the union of mate positions, including bases inside the other mate's skip."""

import subprocess

import pysam


def test_overlap(tmp_path):
    for yc, zc in ((0, 7), (7, 0)):
        _check_tags(tmp_path, yc, zc)


def _check_tags(tmp_path, yc, zc):
    ref = tmp_path / "ref.fa"
    ref.write_text(">chr1\n" + "C" * 200 + "\n")
    pysam.faidx(str(ref))
    bam = tmp_path / f"pair-{yc}.bam"
    with pysam.AlignmentFile(
        bam, "wb", header={"SQ": [{"SN": "chr1", "LN": 200}]}
    ) as out:
        for flag, start, mate, cigar, span in [
            (99, 100, 110, "12M10N18M", 40),
            (147, 110, 100, "30M", -40),
        ]:
            read = pysam.AlignedSegment()
            read.query_name = "pair"
            read.flag = flag
            read.reference_id = read.next_reference_id = 0
            read.reference_start, read.next_reference_start = start, mate
            read.mapping_quality, read.template_length = 60, span
            read.cigarstring = cigar
            read.query_sequence = "C" * 30
            read.query_qualities = [35] * 30
            read.set_tags([("NS", 0), ("Yf", 5), ("Zf", 1), ("Yc", yc), ("Zc", zc)])
            out.write(read)
    pysam.index(str(bam))
    for engine in ("pileup", "auto", "read-walk"):
        result = tmp_path / f"{engine}-{yc}.tsv"
        subprocess.run(
            [
                "countmut",
                "-i",
                bam,
                "-r",
                ref,
                "-o",
                result,
                "-t",
                "1",
                "--engine",
                engine,
                "--target-base",
                "C",
                "-e",
                "([NS] <= 1) and (([Yf] >= 1 and [Zf] <= 3 and bq >= 20) and 1 or 0)",
                "--output-format",
                "{pos}\\t{c1}\\t{c0}",
            ],
            check=True,
        )
        rows = [tuple(map(int, s.split())) for s in result.read_text().splitlines()]
        assert rows == [(pos, 1, 0) for pos in range(100, 140)], engine
