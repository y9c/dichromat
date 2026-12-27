import csv
import gzip
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb


def test_merge():
    script = Path(__file__).resolve().parents[1] / "src/remap_genome.py"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        files = [root / "genes.parquet", root / "genome.parquet"]
        for path, chroms in zip(files, [["rRNA"], ["chr1", "chr22"]]):
            duckdb.sql("""
                SELECT unnest(?) AS Chrom, 1 AS Pos, '+' AS Strand,
                       'AAA' AS Motif, 2 AS Uncon_s, 4 AS Depth_s
            """, params=[chroms]).write_parquet(str(path))
        out = root / "sites.tsv.gz"
        subprocess.run([sys.executable, script, "-b", *files, "-o", out], check=True)
        with gzip.open(out, "rt") as f:
            rows = list(csv.DictReader(f, delimiter="\t"))
        assert [r["Chrom"] for r in rows] == ["chr1", "chr22", "rRNA"]
        assert all(r["Depth_s"] == "4" for r in rows)
