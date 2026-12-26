"""Exercise reference preparation and real transcript-to-genome BAM projection."""

from pathlib import Path
import subprocess
import tempfile

import pysam
import yaml


def test_liftover():
    snakefile = Path(__file__).resolve().with_name("Snakefile")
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
        run("internal_files/liftover_bam/s.bam")
        with pysam.AlignmentFile(root / "internal_files/liftover_bam/s.bam") as result:
            assert result.references == ("chr1", "chr2")
            assert [
                (r.query_name, r.pos, r.cigarstring) for r in result.fetch("chr1")
            ] == [("transcript", 130, "20M100N20M"), ("genome", 400, "40M")]


if __name__ == "__main__":
    test_liftover()
