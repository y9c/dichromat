"""Run with python -m tests.test_mapping after installing Snakemake, samtools and PrismAlign."""

import gzip
import random
import subprocess
import tempfile
from pathlib import Path

import pysam
import yaml

ROOT = Path(__file__).resolve().parents[1]


def _run_mapping(limits, accepted, *, container_defaults=False):
    """The first mate carries substitutions. R2 doubles the scored length."""
    snakefile = ROOT / "Snakefile"
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        ref = "".join(random.Random(8).choices("ATGC", k=1000))
        (root / "test ref.fa").write_text(">ref\n" + ref + "\n")
        (root / "test.gtf").touch()
        config = {
            "mapping": {
                "threads": 4,
                "layers": [{"key": "genome", "role": "main", "scheme": "MK"}],
            },
            "reference": [{"key": "genome", "fa": "test ref.fa", "gtf": "test.gtf"}],
            "samples": {},
        }
        config.update(limits)
        targets = []
        names = ["hit", "one", "three", "miss"]
        reverse = ref[210:310].translate(str.maketrans("ATGC", "TACG"))[::-1]
        for mode, sequences in (("SE", [ref[50:150]]), ("PE", [ref[50:150], reverse])):
            trim = root / ".tmp/trim" / mode
            trim.mkdir(parents=True)
            data = {}
            for n, seq in enumerate(sequences, 1):
                data[f"R{n}"] = f"{mode}_{n}.fq"
                with gzip.open(trim / f"{mode}_run1_R{n}.fq.gz", "wt") as out:
                    for name in names:
                        bases = list(seq)
                        if name == "miss":
                            bases = ["N"] * 100
                        elif n == 1:
                            for pos in (25, 50, 75)[
                                : {"hit": 0, "one": 1, "three": 3}[name]
                            ]:
                                # Transversions cannot be MK conversions on either strand.
                                bases[pos] = bases[pos].translate(
                                    str.maketrans("ACGT", "CATG")
                                )
                        bases = "".join(bases)
                        out.write(f"@{name}\n{bases}\n+\n{'I' * 100}\n")
                targets.append(f"internal_files/fastq/unmapped/{mode}_run1_R{n}.fq.gz")
            config["samples"][mode] = {"data": [data]}
        (root / "config.yaml").write_text(yaml.safe_dump(config))
        configs = (
            [str(snakefile.with_name("default.yaml"))] if container_defaults else []
        )
        if not limits and not container_defaults:
            for cores, limit, expected in [(4, None, 4), (8, None, 8), (16, None, 16),
                                           (16, 6, 6), (4, 8, 4)]:
                if limit is None:
                    config["mapping"].pop("threads", None)
                else:
                    config["mapping"]["threads"] = limit
                (root / "budget.yaml").write_text(yaml.safe_dump(config))
                result = subprocess.run(
                    ["snakemake", *targets, "-s", str(snakefile), "--cores", str(cores),
                     "-np", "--configfiles", str(ROOT / "default.yaml"), "budget.yaml",
                     "--allowed-rules", "prepare_reference", "prepare_mapping",
                     "map_cascade", "finalize_unmapped_fq"],
                    cwd=root, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                )
                assert result.returncode == 0, result.stdout
                assert result.stdout.count(f"-t {expected} --processes") == 2, result.stdout
        subprocess.run(
            [
                "snakemake",
                *targets,
                "-s",
                str(snakefile),
                "--cores",
                "1",
                "--configfiles",
                *configs,
                "config.yaml",
                "--notemp",
                "--allowed-rules",
                "prepare_reference",
                "prepare_mapping",
                "map_cascade",
                "finalize_unmapped_fq",
            ],
            cwd=root,
            check=True,
        )
        for target in targets:
            with gzip.open(root / target, "rt") as fh:
                mode = Path(target).name.split("_")[0]
                assert fh.read().splitlines()[::4] == [
                    "@" + name for name in names if name not in accepted[mode]
                ], (limits, target)
        for mode in ("SE", "PE"):
            summary = root / f"internal_files/stats/map/{mode}/{mode}_run1.summary"
            assert f"genome: {len(accepted[mode])}" in summary.read_text()
            with pysam.AlignmentFile(
                root / f".tmp/map/{mode}/{mode}_run1.genome.bam"
            ) as bam:
                assert [r.query_name for r in bam if not r.is_secondary] == [
                    name
                    for name in accepted[mode]
                    for _ in range(2 if mode == "PE" else 1)
                ], (limits, mode)


def test_mapping():
    default = ["hit", "one"]
    all_hits = [*default, "three"]
    _run_mapping({}, {"SE": all_hits, "PE": all_hits})
    _run_mapping(
        {"max_mismatch_ratio": 0.03},
        {"SE": all_hits, "PE": all_hits},
        container_defaults=True,
    )
    _run_mapping({"max_mismatch_ratio": 0.02}, {"SE": default, "PE": all_hits})
    _run_mapping({"max_mismatch_ratio": 0}, {"SE": ["hit"], "PE": ["hit"]})
    _run_mapping(
        {"max_mismatch_ratio": 0.03, "max_mismatches": 2},
        {"SE": default, "PE": default},
        container_defaults=True,
    )


if __name__ == "__main__":
    test_mapping()
