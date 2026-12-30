"""Reconcile retained placements without changing primary alignments or MAPQ."""

import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import pysam


def test_retained():
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "in.bam"
        with pysam.AlignmentFile(
            str(path), "wb", header={"SQ": [{"SN": "22", "LN": 1000}]}
        ) as src:
            for i, (q, flag, n) in enumerate(
                [
                    ("a", 0, 3),
                    ("orphan", 256, 2),
                    ("b", 0, 1),
                    ("pair", 65, 2),
                    ("a", 256, 3),
                    ("pair", 129, 1),
                    ("a", 2048, 3),
                    ("orphan", 256, 2),
                    ("c", 0, 4),
                    ("pair", 321, 2),
                ]
            ):
                r = pysam.AlignedSegment(src.header)
                r.query_name = q
                r.reference_id = 0
                r.reference_start = 50 * i
                r.flag = flag
                r.query_sequence = "ACGT"
                r.cigarstring = "4M"
                r.set_tag("NH", n)
                r.set_tag("HI", 0)
                src.write(r)
        script = Path(__file__).resolve().parents[1] / "src/project_bam.py"
        with (path.parent / "out.bam").open("wb") as output:
            subprocess.run(
                [sys.executable, script, "--genome", path], stdout=output, check=True
            )
        with pysam.AlignmentFile(str(path.parent / "out.bam")) as bam:
            reads = list(bam)
        assert len(reads) == 8
        assert all(r.get_tag("HI") == 0 and r.mapping_quality == 0 for r in reads)
        assert {r.pos: r.get_tag("NH") for r in reads} == {
            0: 2,
            100: 1,
            150: 2,
            200: 2,
            250: 1,
            300: 2,
            400: 1,
            450: 2,
        }


if __name__ == "__main__":
    test_retained()
