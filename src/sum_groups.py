"""Stream per-group counts and inclusive binomial tails to Parquet."""

import argparse
import logging

import polars as pl
from scipy.stats import binom

MIN_DEPTH = 20
P_TEMPLATE = 0.01


def _tail(batch):
    # Use the survival function directly to retain small upper tails.
    return pl.Series(binom.sf(batch[0].to_numpy() - 1, batch[1].to_numpy(), P_TEMPLATE))


def parse_df(input_file, names):
    if not names or len(set(names)) != len(names):
        raise ValueError("Expected distinct sample names for a group")
    columns = ["Chrom", "Pos", "Strand", "GeneName", "GenePos", "Motif"]
    schema = {c: pl.String for c in columns}
    schema["Pos"] = pl.Int64

    def total(prefix):
        fields = [f"{prefix}_{name}" for name in names]
        schema.update(dict.fromkeys(fields, pl.Int64))
        return pl.sum_horizontal([pl.col(c).fill_null(0) for c in fields])

    depth, uncon = total("Depth"), total("Uncon")
    return (
        pl.scan_csv(input_file, separator="\t", schema_overrides=schema, glob=False)
        .select(*columns, Depth=depth, Uncon=uncon)
        .filter((pl.col("Depth") >= MIN_DEPTH) & (pl.col("Strand") != "."))
        .with_columns(
            M3=pl.col("Motif")
            .str.slice(14, 3)
            .str.to_uppercase()
            .str.replace_all("T", "U"),
            p=pl.map_batches(
                ["Uncon", "Depth"], _tail, return_dtype=pl.Float64, is_elementwise=True
            ),
        )
        .select(*columns, "M3", "Depth", "Uncon", "p")
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("-i", "--input", required=True)
    ap.add_argument("-n", "--names", nargs="+", required=True)
    ap.add_argument("-o", "--output", required=True)
    args = ap.parse_args()
    parse_df(args.input, args.names).sink_parquet(args.output, maintain_order=True)
    logging.info("Wrote %s", args.output)
