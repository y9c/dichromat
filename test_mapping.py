"""Run with python test_mapping.py after installing Snakemake, samtools and PrismAlign."""
import gzip
from pathlib import Path
import random
import subprocess
import tempfile

import pysam
import yaml


def test_mapping():
    snakefile = Path(__file__).resolve().with_name("Snakefile")
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        ref = "".join(random.Random(8).choices("ATGC", k=1000))
        (root / "test ref.fa").write_text(">ref\n" + ref + "\n")
        (root / "test.gtf").touch()
        config = {
            "mapping": {"threads": 4, "layers": [
                {"key": "genome", "role": "main", "scheme": "MK"}]},
            "reference": [{"key": "genome", "fa": "test ref.fa", "gtf": "test.gtf"}],
            "samples": {},
        }
        targets = []
        reverse = ref[210:310].translate(str.maketrans("ATGC", "TACG"))[::-1]
        for mode, sequences in (("SE", [ref[50:150]]), ("PE", [ref[50:150], reverse])):
            trim = root / ".tmp/trim" / mode
            trim.mkdir(parents=True)
            data = {}
            for n, seq in enumerate(sequences, 1):
                data[f"R{n}"] = f"{mode}_{n}.fq"
                with gzip.open(trim / f"{mode}_run1_R{n}.fq.gz", "wt") as out:
                    for name, bases in (("hit", seq), ("miss", "N" * 100)):
                        out.write(f"@{name}\n{bases}\n+\n{'I'*100}\n")
                targets.append(f"internal_files/fastq/unmapped/{mode}_run1_R{n}.fq.gz")
            config["samples"][mode] = {"data": [data]}
        (root / "config.yaml").write_text(yaml.safe_dump(config))
        subprocess.run([
            "snakemake", *targets, "-s", str(snakefile), "--cores", "1",
            "--configfile", "config.yaml", "--notemp", "--allowed-rules",
            "prepare_reference", "prepare_mapping", "map_cascade", "finalize_unmapped_fq",
        ], cwd=root, check=True)
        for target in targets:
            with gzip.open(root / target, "rt") as fh:
                assert fh.read().splitlines()[::4] == ["@miss"]
        for mode in ("SE", "PE"):
            summary = root / f"internal_files/stats/map/{mode}/{mode}_run1.summary"
            assert "genome: 1" in summary.read_text()
            with pysam.AlignmentFile(root / f".tmp/map/{mode}/{mode}_run1.genome.bam") as bam:
                assert [r.query_name for r in bam if not r.is_secondary] == ["hit"] * (2 if mode == "PE" else 1)


if __name__ == "__main__":
    test_mapping()
