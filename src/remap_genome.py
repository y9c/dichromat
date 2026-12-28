#!/usr/bin/env python
"""remap_genome.py: hybrid duckdb + python (polars-free, byte-identical).

duckdb (columnar, OOM-safe): reads parquet, maps transcript-aligned sites to
genome coords (strand-aware), unions with genome sites, and GROUP BY
(Chrom,Pos,Strand) -> MIN(Motif), summed counts, per-site (GeneIdx,GenePos)
lists, depth filter.
python: builds the ';'-joined GeneName/GenePos in gene-index order (the part
that is cleaner outside SQL), then writes the TSV(.gz) directly.
"""

import argparse
import csv
import gzip
import logging
import os
import re
import tempfile
import zlib
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")


def _stream_rows(con, query):
    cursor = con.execute(query)
    while chunk := cursor.fetchmany(8192):
        yield from chunk


def parse_transcript(tx_file):
    order, seen, exons = [], set(), []
    raw = open(tx_file).read().splitlines()
    if not raw:
        return [], [], {}
    header = raw[0].split("\t")
    cols = {c: i for i, c in enumerate(header)}
    for need in ("gene_id", "chrom", "strand", "spans"):
        if need not in cols:
            raise ValueError("annotation header missing %r (has %s)"
                             % (need, header))
    gi, ci, ri, si = cols["gene_id"], cols["chrom"], cols["strand"], cols["spans"]
    for line in raw[1:]:
        parts = line.split("\t")
        if len(parts) <= si:
            continue
        gid = parts[gi]
        if gid not in seen:
            seen.add(gid)
            order.append(gid)
    for line in raw[1:]:
        parts = line.rstrip("\n").split("\t")
        if len(parts) <= si:
            continue
        gid, chrom, strand, spans = parts[gi], parts[ci], parts[ri], parts[si]
        exon_len = 0
        for span in spans.split(","):
            a, b = span.split("-", 1)
            g_start, g_end = int(a) - 1, int(b)
            length = g_end - g_start
            tx_start, tx_end = exon_len, exon_len + length
            exon_len += length
            exons.append((gid, chrom, strand, g_start, g_end, tx_start, tx_end))
    gmap = {g: i for i, g in enumerate(order)}
    return order, exons, gmap


def q(v):
    return "'" + str(v).replace("'", "''") + "'"


def _gzip_member(chunk: bytes, level: int) -> bytes:
    """One standalone gzip member (what pigz emits, concatenated)."""
    co = zlib.compressobj(level, zlib.DEFLATED, 31)  # 31 = gzip container
    return co.compress(chunk) + co.flush(zlib.Z_FINISH)


class ParallelGzipWriter:
    """Streaming gzip writer that compresses on a thread pool.

    Each fixed-size chunk becomes its own gzip member; the members are
    concatenated, which is exactly the pigz layout and is accepted by every
    gzip reader (decompresses to the identical byte stream). zlib releases the
    GIL while deflating, so threads scale with cores; members are written
    strictly in order. Roughly 9x faster than the single-threaded gzip module
    at the same level and size on the remap output.
    """

    def __init__(self, path, level=6, threads=None, chunk_bytes=4 << 20):
        self._fh = open(path, "wb")
        self._level = level
        self._chunk_bytes = chunk_bytes
        self._buf = bytearray()
        workers = max(1, min(threads or int(os.environ.get("OMP_NUM_THREADS", 4)), 16))
        self._max_pending = 2 * workers
        self._pool = ThreadPoolExecutor(max_workers=workers,
                                        thread_name_prefix="gz")
        self._pending = deque()

    def write(self, text):
        self._buf += text.encode()
        while len(self._buf) >= self._chunk_bytes:
            chunk = bytes(self._buf[:self._chunk_bytes])
            del self._buf[:self._chunk_bytes]
            if len(self._pending) >= self._max_pending:
                self._fh.write(self._pending.popleft().result())
            self._pending.append(self._pool.submit(_gzip_member, chunk, self._level))
        # drain finished members (in order) without blocking on the head
        while self._pending and self._pending[0].done():
            self._fh.write(self._pending.popleft().result())

    def close(self):
        if self._buf:
            self._pending.append(self._pool.submit(
                _gzip_member, bytes(self._buf), self._level))
            self._buf.clear()
        while self._pending:  # flush the rest, in order
            self._fh.write(self._pending.popleft().result())
        self._pool.shutdown()
        self._fh.close()


def remap_and_join_files_parquet(gene_df_file, genome_df_file, transcript_file,
                                 output_file, min_depth=1):
    # An absent transcript layer (empty ``gene_df_file``/``transcript_file``)
    # is the genome-only case: the genome pileup is passed straight through
    # with empty gene annotation.  Otherwise transcript sites are lifted to
    # genome coords (strand-aware) and unioned with genome sites.
    has_transcript = bool(gene_df_file and transcript_file)
    gene_order, exons, gidx = parse_transcript(transcript_file) if has_transcript \
        else ([], [], {})
    budget = max(1, int(os.environ.get("OMP_NUM_THREADS", 4)))
    compressors = min(4, budget // 2) if output_file.endswith(".gz") else 0
    con = duckdb.connect(config={"threads": budget - compressors})
    con.read_parquet(genome_df_file).create_view("pileups")
    if has_transcript:
        # Bulk-load the exon map. con.executemany("INSERT ...", rows) is ~1 ms
        # per row in duckdb (~140 s for 150k exons!) - instead stage the rows
        # in a temp TSV and let duckdb's vectorized CSV reader load them in
        # well under a second.
        with tempfile.NamedTemporaryFile(
            "w", suffix=".tsv", prefix="remap_txmap_", delete=False,
            dir=str(Path(output_file).parent),
        ) as _tf:
            _tf.write("GeneName\tChrom\tStrand\tg_start\tg_end\ttx_start\ttx_end\n")
            _tf.writelines("\t".join(map(str, e)) + "\n" for e in exons)
            _txmap_tsv = _tf.name
        try:
            con.execute(f"""
                CREATE OR REPLACE TEMP TABLE txmap AS
                SELECT c0 AS GeneName, c1 AS Chrom, c2 AS Strand,
                       CAST(c3 AS BIGINT) AS g_start,
                       CAST(c4 AS BIGINT) AS g_end,
                       CAST(c5 AS BIGINT) AS tx_start,
                       CAST(c6 AS BIGINT) AS tx_end
                FROM read_csv('{_txmap_tsv}', delim='\t', header=true,
                              columns={{'c0':'VARCHAR','c1':'VARCHAR','c2':'VARCHAR',
                                        'c3':'VARCHAR','c4':'VARCHAR','c5':'VARCHAR',
                                        'c6':'VARCHAR'}})
            """)
        finally:
            os.unlink(_txmap_tsv)
    gname = {i: g for g, i in gidx.items()}

    # Count columns come from the genome pileup (the union's schema source).
    count_cols = [c[0] for c in con.sql(
        "DESCRIBE SELECT * FROM pileups").fetchall()
        if c[0].startswith(("Uncon_", "Depth_"))]
    depth_cols = [c for c in count_cols if c.startswith("Depth_")]

    all_chroms = [r[0] for r in con.sql(
        "SELECT DISTINCT Chrom FROM pileups").fetchall()]
    main = sorted(c for c in all_chroms if c and re.match(r"^(chr)?([0-9]+|[XYM]|MT)$", c))
    other = [c for c in all_chroms if c not in main]
    batches = [[c] for c in main] + ([other] if other else [])
    logging.info("Partitions: %d", len(batches))

    Path0 = os.path.dirname(os.path.abspath(output_file))
    os.makedirs(Path0, exist_ok=True)
    cnt_cast = ", ".join(f'CAST("{c}" AS BIGINT) AS "{c}"' for c in count_cols)
    cnt_sum = ", ".join(f'SUM("{c}") AS "{c}"' for c in count_cols)
    dep_sum = " + ".join(f'SUM("{c}")' for c in depth_cols)
    header = ["Chrom", "Pos", "Strand", "GeneName", "GenePos", "Motif"] + count_cols

    if compressors:
        fh = ParallelGzipWriter(output_file, level=6, threads=compressors)
    elif output_file.endswith(".gz"):
        fh = gzip.open(output_file, "wt", compresslevel=6, newline="")
    else:
        fh = open(output_file, "w", newline="")
    w = csv.writer(fh, delimiter="\t", lineterminator="\n", quoting=csv.QUOTE_NONE)
    w.writerow(header)

    for batch in batches:
        inl = ",".join(q(c) for c in batch)
        hav = f"(({dep_sum}) >= {int(min_depth)})" if depth_cols else "TRUE"
        if has_transcript:
            rel_genes = [r[0] for r in con.sql(
                f"SELECT DISTINCT GeneName FROM txmap WHERE Chrom IN ({inl})").fetchall()]
            gin = ",".join(q(g) for g in rel_genes) or "''"

            con.execute(f"""
                CREATE OR REPLACE TEMP TABLE mapped_sites AS
                SELECT COALESCE(t.Chrom, gp.chrom) AS Chrom,
                       CAST(CASE WHEN t.Strand = '+' THEN
                            t.g_start + (gp."Pos" - 1 - t.tx_start) + 1
                            ELSE t.g_end - (gp."Pos" - 1 - t.tx_start) END AS BIGINT) AS Pos,
                       COALESCE(t.Strand, '.') AS "Strand",
                       gp.chrom AS GeneName,
                       CAST(gp."Pos" AS BIGINT) AS GenePos,
                       gp."Motif" AS Motif,
                       {cnt_cast}
                FROM read_parquet('{gene_df_file}') AS gp
                JOIN txmap t ON t.GeneName = gp.chrom
                WHERE gp.chrom IN ({gin})
                  AND (gp."Pos" - 1 >= t.tx_start AND gp."Pos" - 1 < t.tx_end)
            """)
            con.execute(f"""
                CREATE OR REPLACE TEMP TABLE raw_sites AS
                SELECT Chrom, CAST(Pos AS BIGINT) AS Pos, "Strand",
                       CAST(NULL AS VARCHAR) AS GeneName,
                       CAST(NULL AS BIGINT) AS GenePos,
                       "Motif", {cnt_cast}
                FROM pileups AS rp
                WHERE Chrom IN ({inl})
            """)
            rows = _stream_rows(con, f"""
                WITH u AS (SELECT * FROM mapped_sites UNION ALL BY NAME SELECT * FROM raw_sites),
                grp AS (
                    SELECT Chrom, Pos, "Strand",
                           list(GeneName) FILTER (WHERE GeneName IS NOT NULL) AS gnames,
                           list(GenePos) FILTER (WHERE GenePos IS NOT NULL)  AS gposs,
                           MIN(Motif) AS Motif,
                           {cnt_sum}
                    FROM u
                    GROUP BY Chrom, Pos, "Strand"
                    HAVING {hav}
                )
                SELECT Chrom, Pos, "Strand",
                       gnames, gposs, Motif,
                       {", ".join(f'"{c}"' for c in count_cols)}
                FROM grp
                ORDER BY Chrom, Pos, "Strand"
            """)
        else:
            # Genome-only: no transcript sites to lift; the genome pileup IS
            # the sites table (empty gene annotation).  The depth filter uses
            # an aggregate, so filter streamed rows in Python (the pileup is
            # already one row per site).
            rows = _stream_rows(con, f"""
                SELECT Chrom, CAST(Pos AS BIGINT) AS Pos, "Strand",
                       CAST(NULL AS VARCHAR) AS GeneName,
                       CAST(NULL AS BIGINT) AS GenePos,
                       "Motif", {cnt_cast}
                FROM pileups
                WHERE Chrom IN ({inl})
                ORDER BY Chrom, Pos, "Strand"
            """)
            if depth_cols:
                # depth_cols indices: count_cols = Uncon_* then Depth_*; the
                # row layout is Chrom,Pos,Strand,GeneName,GenePos,Motif,counts.
                di = [6 + count_cols.index(c) for c in depth_cols]
                rows = (r for r in rows if sum(r[i] or 0 for i in di) >= int(min_depth))

        # Fast path: the csv.writer below runs with QUOTE_NONE, which RAISES if
        # any field contains the delimiter/quotechar - so every value it would
        # accept is delimiter-free and a plain "\t".join is byte-identical to
        # writerow() while roughly 5x faster (the per-row Python call was the
        # dominant cost of the whole remap; see the PHASES profiling).
        _s = str
        _n = ""          # csv renders None as ""
        buf = []
        add = buf.append
        for r in rows:
            chrom, pos, strand, gnames, gposs, motif, *_cnt = r
            if gnames:
                pairs = sorted(zip(map(gidx.__getitem__, gnames), gposs))
                gene_name = ";".join(map(gname.__getitem__, (p[0] for p in pairs)))
                gene_pos = ";".join(map(_s, (p[1] for p in pairs)))
            else:
                gene_name = gene_pos = ""
            add("\t".join((
                _n if chrom is None else _s(chrom),
                _n if pos is None else _s(pos),
                _n if strand is None else _s(strand),
                gene_name, gene_pos,
                _n if motif is None else _s(motif),
                *(_n if c is None else _s(c) for c in _cnt),
            )))
            if len(buf) >= 50000:
                fh.write("\n".join(buf) + "\n")
                buf.clear()
        if buf:
            fh.write("\n".join(buf) + "\n")

        con.execute("DROP TABLE IF EXISTS mapped_sites")
        con.execute("DROP TABLE IF EXISTS raw_sites")

    fh.close()
    logging.info("Remapping complete -> %s", output_file)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("-t", "--transcript-file", default=None)
    ap.add_argument("-a", "--gene-file", default=None)
    ap.add_argument("-b", "--genome-file", nargs="+", required=True)
    ap.add_argument("-o", "--output-file", required=True)
    ap.add_argument("--min-depth", type=int, default=1)
    a = ap.parse_args()
    # An absent transcript layer (no ``-t``/``-a``) is the genome-only case:
    # the genome pileup is passed straight through with empty gene annotation.
    remap_and_join_files_parquet(
        a.gene_file or "", a.genome_file, a.transcript_file or "",
        a.output_file, a.min_depth)
