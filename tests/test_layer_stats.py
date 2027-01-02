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


def test_rnaseq_worker_budget(tmp_path):
    for cores, budget in [(2, 2), (4, 4), (16, 8)]:
        _check_worker_budget(tmp_path / str(cores), cores, budget)


def _check_worker_budget(tmp_path, cores, budget):
    """Exercise the rule with the pinned CLI and with parallel QC support."""
    rules = (Path(__file__).parents[1] / "workflow/alignments.smk").read_text()
    snippet = rules[rules.index("rule rnaseq_qc:") : rules.index("rule liftover_bam:")]
    for supported in (False, True):
        root = tmp_path / str(supported)
        (root / "genome").mkdir(parents=True)
        for path in ("genome/s.bam", "genome/s.bam.bai", "ref.gtf"):
            (root / path).touch()
        (root / "Snakefile").write_text(
            "from pathlib import Path\nfrom types import SimpleNamespace\n"
            "INTERNALDIR = Path('internal')\nBENCHDIR = Path('bench')\n"
            "PATH = SimpleNamespace(coralsnake='bash mock.sh')\n"
            "SITE_REF_KEY='genome'\nREF={'genome':{'gtf':'ref.gtf'}}\n"
            "SAMPLE2DATA={'s':['run']}\ndef is_pe(*args): return True\n" + snippet
        )
        (root / "mock.sh").write_text(
            'if [[ "$2" == --help ]]; then echo '
            + ("--threads" if supported else "--sample")
            + '; exit 0; fi\nprintf "%s\\n" "$@" >args\n'
            'touch internal/qc/rnaseq/s.{metrics,gene_reads,gene_tpm,exon_reads}.tsv\n'
        )
        subprocess.run(
            ["snakemake", "--cores", str(cores), "internal/qc/rnaseq/s.metrics.tsv"],
            cwd=root, check=True,
        )
        args = (root / "args").read_text().splitlines()
        assert ("--threads" in args) == supported
        if supported:
            assert args[args.index("--threads") + 1] == str(budget)
