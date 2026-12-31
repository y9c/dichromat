#!/usr/bin/env python
"""polars-free version of mqc_sites.py; heavy aggregation pushed into duckdb
(columnar pushdown + spilling => lower RAM than full parquet loads).

Produces the same QC tables as the polars version:
  * motif conversion tables (transcript / genome)
  * per-library summary (count, mean depth, mean/max ratio)
  * per-library ratio & depth histograms (identical bins)

Division-by-zero (u/d, d=0) follows IEEE like polars (inf/nan).
"""

import argparse
import logging
import os
import sys

import duckdb
import numpy as np

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")


def _fmt(v):
    """Match polars' TSV float/int rendering closely ("NaN"/"inf" casing)."""
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        if v != v:          # NaN
            return "NaN"
        return str(v)       # inf / -inf / finite (py3 str(v)==repr(v))
    return str(v)


def sql_literal(value):
    return "'" + value.replace("'", "''") + "'"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("heatmap_output")
    parser.add_argument("summary_output")
    parser.add_argument("dist_output")
    parser.add_argument("depth_output")
    # Legacy positional transcript/genome table outputs (optional: only used
    # when no --reftype-table is given).
    parser.add_argument("transcript_table_output", nargs="?")
    parser.add_argument("genome_table_output", nargs="?")
    # Per-reftype motif-ratio table outputs: ``--reftype-table reftype=path``
    # (repeatable).  Config-driven so a genome-only run passes just
    # ``--reftype-table genome=...``; the historical transcript+genome cascade
    # passes both.  Falls back to the legacy positional transcript/genome pair
    # when no --reftype-table is given.
    parser.add_argument("--reftype-table", nargs="+", action="append",
                        default=[], metavar="reftype=path")
    parser.add_argument("--motif-files", nargs="+")
    parser.add_argument("--sites-file", nargs="+")
    parser.add_argument("--target-base", default="A")
    args = parser.parse_args()

    # Normalize --reftype-table into an ordered {reftype: output} map.
    reftype_tables = {}
    for group in args.reftype_table:
        for item in group:
            if "=" in item:
                rt, path = item.split("=", 1)
                reftype_tables[rt] = path
    # Legacy positional fallback (transcript_table_output, genome_table_output).
    if not reftype_tables:
        legacy = [
            ("transcript", args.transcript_table_output),
            ("genome", args.genome_table_output),
        ]
        reftype_tables = {rt: p for rt, p in legacy if p}

    if not args.sites_file:
        logging.error("No sites file provided.")
        return

    try:
        con = duckdb.connect(config={"threads": int(os.environ.get("OMP_NUM_THREADS", 4))})
        parts = []
        for f in args.sites_file:
            if f.endswith(".parquet"):
                parts.append(f"(SELECT * FROM read_parquet({sql_literal(f)}))")
            else:
                parts.append(f"(SELECT * FROM read_csv_auto({sql_literal(f)}, delim='\\t', header=true))")
        sites_sql = "\nUNION ALL BY NAME\n".join(parts)

        fields = con.sql(f"SELECT * FROM ({sites_sql}) LIMIT 0").columns
        depth_cols = sorted(c for c in fields if c.startswith("Depth_"))
        libraries = [c.removeprefix("Depth_") for c in depth_cols]
        if not libraries:
            logging.warning("No depth columns found in sites file.")
            return

        # 1. MOTIF HEATMAP tables (final)
        if args.motif_files:
            logging.info("Processing motif conversion files...")
            motif_parts = []
            for f in args.motif_files:
                name = os.path.basename(f)
                if reftype_tables:
                    matches = [rt for rt in reftype_tables if name.endswith(f".{rt}.tsv")]
                    if len(matches) != 1:
                        raise ValueError(f"Expected one reference layer for {name}: {matches}")
                    reftype = matches[0]
                else:
                    _, reftype, _ = name.rsplit(".", 2)
                motif_parts.append(
                    f"(SELECT *, {sql_literal(reftype)} AS reftype"
                    f" FROM read_csv_auto({sql_literal(f)}, delim='\\t', header=true))")
            if motif_parts:
                agg_sql = (
                    "SELECT Motif, reftype,"
                    " SUM(CAST(Unconverted AS DOUBLE))/NULLIF(SUM(CAST(Depth AS DOUBLE)),0) AS Ratio"
                    f" FROM ({' UNION ALL BY NAME '.join(motif_parts)})"
                    " GROUP BY Motif, reftype")
                rows = con.sql(agg_sql).fetchall()
                # Write the full aggregated motif heatmap (Motif, reftype, Ratio)
                with open(args.heatmap_output, "w", newline="") as fh:
                    fh.write("\t".join(["Motif", "reftype", "Ratio"]) + "\n")
                    for m, t, r in sorted(rows, key=lambda x: (x[1], x[0])):
                        fh.write("\t".join([str(m), str(t), _fmt(r)]) + "\n")
                for reftype, out_path in reftype_tables.items():
                    sub = sorted([(m, r) for m, t, r in rows if t == reftype],
                                 key=lambda x: x[0])
                    # Always write the table (empty if no motifs for this
                    # reftype) so Snakemake sees all declared outputs.
                    with open(out_path, "w", newline="") as fh:
                        fh.write("\t".join(str(m) for m, _ in sub) + "\n")
                        fh.write("\t".join(_fmt(r) for _, r in sub) + "\n")

        # 2. Per-library summary (columnar aggregate, tiny result => low RAM)
        logging.info("Aggregating site summaries in duckdb...")
        aggs = []
        for lib in libraries:
            dcol = f"Depth_{lib}"
            ucol = f"Uncon_{lib}"
            aggs.append(f'COUNT(*) FILTER (WHERE "{dcol}" > 0) AS "cnt_{lib}"')
            aggs.append(f'SUM(CAST("{dcol}" AS DOUBLE)) AS "sumd_{lib}"')
            aggs.append(f'SUM(CAST("{ucol}" AS DOUBLE)/NULLIF(CAST("{dcol}" AS DOUBLE), 0)) AS "sumr_{lib}"')
            aggs.append(f'MAX(CAST("{ucol}" AS DOUBLE)/NULLIF(CAST("{dcol}" AS DOUBLE), 0)) AS "maxr_{lib}"')
        if "Strand" in fields:
            for col in depth_cols:
                aggs.extend(f"""COUNT(*) FILTER (WHERE "{col}" > 0 AND Strand = '{strand}')""" for strand in ("+", "-"))
                aggs.append(f'COUNT(*) FILTER (WHERE "{col}" >= 10)')
        one = con.execute(f"SELECT {', '.join(aggs)} FROM ({sites_sql})").fetchone()

        summary_rows = []
        for i, lib in enumerate(libraries):
            cnt = one[4 * i]
            if cnt is not None and cnt > 0:
                summary_rows.append({
                    "Sample": lib,
                    "Total Sites": int(cnt),
                    "Mean Depth": one[4 * i + 1] / cnt,
                    "Mean Ratio": one[4 * i + 2] / cnt,
                    "Max Ratio": one[4 * i + 3],
                })
            else:
                summary_rows.append(dict.fromkeys(["Mean Depth","Mean Ratio","Max Ratio"],"NA") | {"Sample":lib,"Total Sites":0})
        cols = ["Sample", "Total Sites", "Mean Depth", "Mean Ratio", "Max Ratio"]
        if "Strand" in fields:
            extra = ["Plus sites", "Minus sites", "Sites at least 10x"]
            cols += extra
            for i, row in enumerate(summary_rows):
                offset = len(libraries)*4 + 3*i
                row.update(zip(extra,one[offset:offset+3]))
        with open(args.summary_output, "w", newline="") as fh:
            fh.write("\t".join(cols) + "\n")
            for r in summary_rows:
                fh.write("\t".join(_fmt(v) for v in
                         [r[k] for k in cols]) + "\n")

        # 3. All histograms share a scan.
        logging.info("Building histograms...")
        ratio_bins = np.linspace(0, 1, 51)
        depth_bins = np.logspace(0, 5, 51)
        ratio_keys = ["Ratio"] + libraries
        depth_keys = ["Depth"] + libraries
        ratio_hist = [[f"{(a + b) / 2:.2f}" for a, b in zip(ratio_bins[:-1], ratio_bins[1:])]]
        depth_hist = [[round((a + b) / 2, 4) for a, b in zip(depth_bins[:-1], depth_bins[1:])]]
        # DuckDB bins are right-closed. Move internal edges one float down
        # to preserve NumPy's [left, right) bins and inclusive last edge.
        def edges(bins):
            return np.nextafter(bins[1:-1], -np.inf).tolist() + [float(bins[-1])]

        re, de = edges(ratio_bins), edges(depth_bins)
        aggregates = []
        for lib in libraries:
            key = lib.replace('"', '""')
            d, u = f'"Depth_{key}"', f'"Uncon_{key}"'
            aggregates.extend([
                f"histogram({u}::DOUBLE / NULLIF({d},0), $1::DOUBLE[]) "
                f"FILTER (WHERE {d} > 0 AND {u} >= 0)",
                f"histogram(least({d}::DOUBLE, 100000), $2::DOUBLE[]) "
                f"FILTER (WHERE {d} >= 1)",
            ])
        counts = con.execute(f"SELECT {', '.join(aggregates)} FROM ({sites_sql})", [re, de]).fetchone()
        for i in range(len(libraries)):
            ratio_hist.append([(counts[2*i] or {}).get(b, 0) for b in re])
            depth_hist.append([(counts[2*i+1] or {}).get(b, 0) for b in de])

        def _write_hist(path, keys, hist):
            with open(path, "w", newline="") as fh:
                fh.write("\t".join(keys) + "\n")
                for i in range(len(hist[0])):
                    fh.write("\t".join(_fmt(col[i]) for col in hist) + "\n")

        _write_hist(args.dist_output, ratio_keys, ratio_hist)
        _write_hist(args.depth_output, depth_keys, depth_hist)
        logging.info("MQC Site Aggregation Complete.")

    except Exception as e:
        logging.error(f"Error in mqc_sites: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
