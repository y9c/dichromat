import csv
import gzip
import os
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
        for threads in (1, 2, 4):
            subprocess.run(
                [sys.executable, script, "-b", *files, "-o", out],
                env={**os.environ, "OMP_NUM_THREADS": str(threads)},
                check=True,
            )
            with gzip.open(out, "rt") as f:
                rows = list(csv.DictReader(f, delimiter="\t"))
            assert [r["Chrom"] for r in rows] == ["chr1", "chr22", "rRNA"]
            assert all(r["Depth_s"] == "4" for r in rows)

        from src.remap_genome import ParallelGzipWriter

        writer = ParallelGzipWriter(out, threads=2, chunk_bytes=31)
        text = "ACGT" * 10000
        writer.write(text)
        assert len(writer._pending) <= 4
        writer.close()
        assert gzip.decompress(out.read_bytes()).decode() == text


def test_merge_batches():
    from src.remap_genome import remap_and_join_files_parquet

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        path = tmp_path / "genome.parquet"
        duckdb.sql("""
            SELECT 'chr1' AS Chrom, i AS Pos, '+' AS Strand, 'AAA' AS Motif,
                   0 AS Uncon_s, i % 3 AS Depth_s
            FROM range(20001) t(i) ORDER BY i DESC
        """).write_parquet(str(path))
        out = tmp_path / "sites.tsv"
        remap_and_join_files_parquet("", [str(path)], "", str(out), 2)
        with out.open() as f:
            rows = csv.DictReader(f, delimiter="\t")
            assert [int(r["Pos"]) for r in rows] == list(range(2, 20001, 3))

        annotation = tmp_path / "tx.tsv"
        annotation.write_text("gene_id\tchrom\tstrand\tspans\ntx\tchr1\t+\t1-20001\n")
        gene = tmp_path / "tx.parquet"
        duckdb.sql("""
            SELECT 'tx' AS Chrom, 8193 AS Pos, 'AAA' AS Motif,
                   1 AS Uncon_s, 3 AS Depth_s
        """).write_parquet(str(gene))
        remap_and_join_files_parquet(str(gene), [str(path)], str(annotation), str(out), 0)
        with out.open() as f:
            rows = list(csv.DictReader(f, delimiter="\t"))
        assert len(rows) == 20001
        assert rows[8193]["GeneName"] == "tx"
        assert rows[8193]["Depth_s"] == "3"
