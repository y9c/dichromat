"""Check that post-deduplication statistics use the right source in each mode."""

import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory


def test_layer_stats():
    rules = (Path(__file__).parents[1] / "workflow/alignments.smk").read_text()
    snippet = rules[rules.index("rule stat_dedup:") : rules.index("rule rnaseq_qc:")]
    for enabled in (False, True):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "Snakefile").write_text(
                "from pathlib import Path\nfrom types import SimpleNamespace\n"
                "INTERNALDIR = Path('internal')\nBENCHDIR = Path('bench')\n"
                "PATH = SimpleNamespace(samtools='samtools')\n"
                f"MARKDUP = {enabled}\n" + snippet
            )
            output = root / "internal/stats/dedup"
            if enabled:
                bam = root / "internal/bam/sample.genome.bam"
                bam.parent.mkdir(parents=True)
                subprocess.run(
                    ["samtools", "view", "-b", "-o", bam, "-"],
                    input=b"@SQ\tSN:ref\tLN:200\na\t0\tref\t1\t60\t4M\t*\t0\t0\tAAAA\tIIII\n",
                    check=True,
                )
            else:
                earlier = root / "internal/stats/combined"
                earlier.mkdir(parents=True)
                (earlier / "sample.genome.txt").write_text("existing stats\n")
                (earlier / "sample.genome.count").write_text("42\n")
            subprocess.run(
                [
                    "snakemake",
                    "--cores",
                    "2",
                    "internal/stats/dedup/sample.genome.count",
                ],
                cwd=root,
                check=True,
            )
            assert (output / "sample.genome.count").read_text().strip() == (
                "1" if enabled else "42"
            )
            stat = (output / "sample.genome.txt").read_bytes()
            assert stat == (
                subprocess.check_output(["samtools", "flagstat", "-O", "TSV", bam])
                if enabled
                else b"existing stats\n"
            )
