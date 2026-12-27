"""Exercise the documented 2BRL3 trimming scheme with a short read-through pair."""
from pathlib import Path
import re
import shutil
import subprocess

import pytest


@pytest.mark.skipif(not shutil.which("cutseq"), reason="requires cutseq")
def test_cam_insert(tmp_path):
    readme = (Path(__file__).parents[1] / "README.md").read_text()
    scheme = re.search(r"^adapter: (\S+)$", readme, re.M)[1]
    insert = "GCTCAGATTAGCAGTGTTTCAGAGACTTCAAGCCA"
    umi = "TCGCTT"

    def rc(seq):
        return seq.translate(str.maketrans("ACGT", "TGCA"))[::-1]

    molecule = "AG" + insert + rc(umi + "TCCG")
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
