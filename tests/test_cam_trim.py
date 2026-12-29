"""Exercise the 2BRL3 trimming scheme with a short read-through pair."""
import subprocess
from pathlib import Path

import yaml


def test_cam_insert(tmp_path):
    config = Path(__file__).parent / "release" / "cam.yaml"
    scheme = yaml.safe_load(config.read_text())["samples"]["cam"]["adapter"]
    assert scheme == "ECLIP10"
    insert = "GCTCAGATTAGCAGTGTTTCAGAGACTTCAAGCCA"
    umi = "TCGCTTTCCG"

    def rc(seq):
        return seq.translate(str.maketrans("ACGT", "TGCA"))[::-1]

    molecule = "AG" + insert + rc(umi + "A")
    for i, seq in enumerate((molecule + "AGATCGGAAGAGCACACGTC",
                             rc(molecule) + "AGATCGGAAGAGCGTCGTGT"), 1):
        (tmp_path / f"{i}.fq").write_text(f"@pair\n{seq}\n+\n{'I' * len(seq)}\n")
    subprocess.run(["cutseq", "-A", scheme, "-t", "1", "-m", "20", "-o",
                    "a.fq", "b.fq", "1.fq", "2.fq"], cwd=tmp_path, check=True)
    for file, expected in (("a.fq", insert), ("b.fq", rc(insert))):
        name, seq, _, quality = (tmp_path / file).read_text().splitlines()
        assert name == "@pair_" + umi
        assert seq == expected
        assert len(quality) == len(insert)


def test_unstranded_readthrough_is_not_a_five_prime_primer(tmp_path):
    insert = "GCTCAGATTAGCAGTGTTTCAGAGACTTCAAGCCA"
    adapter = "AGATCGGAAGAGCACACGTC"
    dimer = adapter + "TGAACTCCAGTCACTACTCGATCTCGTATGCCGTCTTCTGCTTG"
    with (tmp_path / "reads.fq").open("w") as f:
        for name, seq in [("empty", dimer), ("real", "AC" + insert + "TT" + adapter)]:
            f.write(f"@{name}\n{seq}\n+\n{'I' * len(seq)}\n")
    subprocess.run(["cutseq", "-A", "UNSTRANDED", "-t", "1", "-m", "20",
                    "-o", "clean.fq", "reads.fq"], cwd=tmp_path, check=True)
    assert (tmp_path / "clean.fq").read_text().splitlines() == [
        "@real", insert, "+", "I" * len(insert)
    ]
