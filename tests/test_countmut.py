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


def test_selected_mate(tmp_path):
    """A passing R2 must survive a tied terminal R1. Count both mates only once."""
    import csv
    import gzip
    from pathlib import Path
    import yaml

    repo = Path(__file__).resolve().parents[1]
    work = tmp_path / "paired_gate"
    ref = work / "internal_files/ref/genome.fa"
    ref.parent.mkdir(parents=True)
    ref.write_text(">chr1\n" + "A" * 200 + "\n")
    pysam.faidx(str(ref))
    bam = work / "genome/pe.bam"
    bam.parent.mkdir()
    with pysam.AlignmentFile(
        bam, "wb", reference_names=["chr1"], reference_lengths=[200]
    ) as out:
        for start, flag, mate, length in [(40, 99, 45, 30), (45, 147, 40, 30)]:
            read = pysam.AlignedSegment(out.header)
            read.query_name = "m0"
            read.flag = flag
            read.reference_id = read.next_reference_id = 0
            read.reference_start = start
            read.next_reference_start = mate
            read.mapping_quality = 60
            read.template_length = 35 if flag == 99 else -35
            read.cigarstring = "30M"
            read.query_sequence = "A" * length
            read.query_qualities = [35] * length
            read.set_tags([("NS", 0), ("Yf", 5), ("Zf", 1)])
            out.write(read)
    pysam.index(str(bam))
    cfg = yaml.safe_load((repo / "config_ecoli.yaml").read_text())
    cfg.pop("container", None)
    cfg["pileup_ct"] = False
    cfg["mapping"]["library"] = "F"
    cfg["samples"] = {
        "pe": {"adapter": "STRANDED", "data": [{"R1": "one.fq", "R2": "two.fq"}]}
    }
    for filename in ("one.fq", "two.fq"):
        (work / filename).write_text("@m0\n" + "A" * 30 + "\n+\n" + "I" * 30 + "\n")
    (work / "config.yaml").write_text(yaml.safe_dump(cfg))
    target = "internal_files/stats/ratio/by_motif/pe.genome.tsv"
    subprocess.run(
        [
            "snakemake",
            target,
            "-s",
            repo / "Snakefile",
            "--cores",
            "2",
            "--configfiles",
            "config.yaml",
            "--allowed-rules",
            "run_countmut",
            "motif_rate",
        ],
        cwd=work,
        check=True,
    )
    with gzip.open(
        work / "internal_files/pileup/per_sample/pe.genome.tsv.gz", "rt"
    ) as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    assert [(int(r["pos"]), int(r["u1"])) for r in rows] == [
        (x, 1) for x in range(43, 74)
    ]
    with (work / target).open() as f:
        (row,) = csv.DictReader(f, delimiter="\t")
    assert [int(row[k]) for k in ("Count", "Depth", "Count_all", "Depth_all")] == [
        31,
        31,
        35,
        35,
    ]
