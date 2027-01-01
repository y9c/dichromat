"""Exercise reference preparation and real transcript-to-genome BAM projection."""

from pathlib import Path
import subprocess
import tempfile
import sys

import pysam
import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_liftover():
    snakefile = ROOT / "Snakefile"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "ref 1.fa").write_text(">chr1\n" + "A" * 500 + "\n")
        (root / "ref 2.fa").write_text(">chr2\n" + "C" * 200 + "\n")
        attrs = 'gene_id "gene1"; transcript_id "tx1"; gene_name "Gene"; gene_biotype "coding";'
        (root / "ref.gtf").write_text(
            "".join(
                f"chr1\ttest\t{kind}\t{left}\t{right}\t.\t+\t.\t{attrs}\n"
                for kind, left, right in [
                    ("gene", 51, 350),
                    ("transcript", 51, 350),
                    ("exon", 51, 150),
                    ("exon", 251, 350),
                ]
            )
        )
        config = {
            "mapping": {
                "layers": [{"key": k, "scheme": "MK"} for k in ("transcript", "genome")]
            },
            "reference": [
                {"key": "genome", "fa": ["ref 1.fa", "ref 2.fa"], "gtf": "ref.gtf"},
                {"key": "transcript", "gtf": "ref.gtf", "liftover": "genome"},
            ],
            "samples": {"s": {"data": [{"R1": "reads.fq"}]}},
        }
        (root / "config.yaml").write_text(yaml.safe_dump(config))

        def run(target):
            subprocess.run(
                [
                    "snakemake",
                    target,
                    "-s",
                    snakefile,
                    "--cores",
                    "1",
                    "--configfiles",
                    "config.yaml",
                    "--allowed-rules",
                    "prepare_reference",
                    "liftover_bam",
                ],
                cwd=root,
                check=True,
            )

        run("internal_files/ref/transcript.fa")
        bam = root / "internal_files/bam"
        bam.mkdir(exist_ok=True)
        for layer in ("genome", "transcript"):
            with pysam.FastaFile(str(root / f"internal_files/ref/{layer}.fa")) as fa:
                header = {
                    "SQ": [
                        {"SN": k, "LN": n} for k, n in zip(fa.references, fa.lengths)
                    ]
                }
            with pysam.AlignmentFile(
                str(bam / f"s.{layer}.bam"), "wb", header=header
            ) as out:
                read = pysam.AlignedSegment(out.header)
                read.query_name = layer
                read.query_sequence = "A" * 40
                read.reference_id = 0
                read.reference_start = 80 if layer == "transcript" else 400
                read.cigarstring = "40M"
                read.mapping_quality = 50
                out.write(read)
        run("genome/s.bam")
        with pysam.AlignmentFile(root / "genome/s.bam") as result:
            tx, direct = list(result.fetch("chr1"))
            assert tx.get_tag("TX") == "tx1,+80,40M", tx
            assert tx.get_tag("GX") == "gene1"
            assert not direct.has_tag("TX")
            assert result.references == ("chr1", "chr2")
            assert [
                (r.query_name, r.pos, r.cigarstring) for r in result.fetch("chr1")
            ] == [("transcript", 130, "20M100N20M"), ("genome", 400, "40M")]


def test_negative_pair():
    for workers in (1, 3):
        for grouped in (False, True):
            check_negative_pair(workers, grouped)


def check_negative_pair(workers, grouped):
    script = ROOT / "src/project_bam.py"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "tx.tsv").write_text(
            "gene_id\ttranscript_id\tgene_name\tchrom\tstrand\tspans\n"
            "g\ttx\tGene\tchr1\t-\t51-150,251-350\n"
        )
        with pysam.AlignmentFile(
            root / "genome.bam", "wb", header={"SQ": [{"SN": "chr1", "LN": 500}]}
        ):
            pass
        with pysam.AlignmentFile(
            root / "tx.bam", "wb", header={"SQ": [{"SN": "tx", "LN": 200}]}
        ) as out:
            for flag, start, length, mate in [(99, 0, 10, 80), (147, 80, 30, 0)]:
                read = pysam.AlignedSegment(out.header)
                read.query_name = "pair"
                read.flag = flag
                read.reference_id = read.next_reference_id = 0
                read.reference_start = start
                read.next_reference_start = mate
                read.query_sequence = "A" * length
                read.query_qualities = list(range(length))
                read.cigarstring = f"{length}M"
                read.set_tag("NH", 1)
                read.set_tag("MD", str(length))
                out.write(read)
        with open(root / "out.bam", "wb") as out:
            subprocess.run(
                [
                    sys.executable,
                    script,
                    "--genome",
                    "genome.bam",
                    "--bams",
                    "tx.bam",
                    "--annotations",
                    "tx.tsv",
                    "--paired",
                    "--workers", str(workers),
                    *(["--grouped"] if grouped else []),
                ],
                cwd=root,
                stdout=out,
                check=True,
            )
        with pysam.AlignmentFile(root / "out.bam") as bam:
            a, b = sorted(bam, key=lambda r: r.is_read2)
            assert (a.pos, b.pos, a.pnext, b.pnext) == (340, 140, 140, 340)
            assert (a.template_length, b.template_length) == (-210, 210)
            assert a.is_reverse and not b.is_reverse and b.mate_is_reverse
            assert b.cigarstring == "10M100N20M"
            assert a.get_tag("TX") == "tx,+0,10M"
            assert b.get_tag("TX") == "tx,-80,30M"
            assert a.get_tag("GN") == "Gene" and a.get_tag("NH") == 1
            assert a.query_sequence == "T" * 10 and a.query_qualities[0] == 9


def test_map_to_genome():
    import gzip
    import random

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        seq = "".join(random.Random(8).choices("ACGT", k=1500))
        (root / "ref.fa").write_text(">chr1\n" + seq + "\n")
        attrs = (
            'gene_id "g"; transcript_id "tx1"; gene_name "Gene"; gene_biotype "coding";'
        )
        (root / "ref.gtf").write_text(
            "".join(
                f"chr1\ttest\t{k}\t{a}\t{b}\t.\t+\t.\t{attrs}\n"
                for k, a, b in [
                    ("gene", 51, 550),
                    ("transcript", 51, 550),
                    ("exon", 51, 200),
                    ("exon", 401, 550),
                ]
            )
        )
        trim = root / ".tmp/trim/SE"
        trim.mkdir(parents=True)
        with gzip.open(trim / "s_run1_R1.fq.gz", "wt") as f:
            for name, bases in [
                ("junction", seq[150:200] + seq[400:450]),
                ("direct", seq[900:1000]),
            ]:
                f.write(f"@{name}\n{bases}\n+\n{'I' * 100}\n")
        config = dict(
            markdup=False,
            mapping=dict(
                threads=2,
                layers=[
                    dict(
                        key=k,
                        role="main",
                        scheme="MK",
                        engine="bwamem3",
                        engine_kind="backend",
                        ref_strand="fwd",
                    )
                    for k in ("transcript", "genome")
                ],
            ),
            reference=[
                dict(key="genome", fa=["ref.fa"], gtf="ref.gtf"),
                dict(key="transcript", gtf="ref.gtf", liftover="genome"),
            ],
            samples={"s": {"data": [{"R1": "reads.fq"}]}},
        )
        (root / "config.yaml").write_text(yaml.safe_dump(config))
        subprocess.run(
            [
                "snakemake",
                "genome/s.bam",
                "-s",
                ROOT / "Snakefile",
                "--cores",
                "2",
                "--configfiles",
                "config.yaml",
                "--allowed-rules",
                "prepare_reference",
                "prepare_mapping",
                "map_cascade",
                "finalize_map_bam",
                "combine_bams",
                "drop_duplicates",
                "liftover_bam",
            ],
            cwd=root,
            check=True,
        )
        with pysam.AlignmentFile(root / "genome/s.bam") as bam:
            a, b = bam.fetch("chr1")
            assert (a.reference_start, a.cigarstring, a.get_tag("TX")) == (
                150,
                "50M200N50M",
                "tx1,+100,100M",
            )
            assert b.reference_start == 900 and not b.has_tag("TX")


if __name__ == "__main__":
    test_liftover()
    test_negative_pair()
    test_map_to_genome()
