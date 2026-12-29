#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Copyright © 2025 Ye Chang yech1990@gmail.com
# Distributed under terms of the GNU license.
#
# Created: 2025-01-21 21:21

import argparse
import json
import logging
import pickle
from collections import defaultdict

import numpy as np
import polars as pl
from scipy.optimize import curve_fit
from scipy.special import betainc

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)

MIN_DEPTH = 10
MIN_RATIO = 0.1


def expected_unconverted_rate(x, a, b):
    return a * np.exp(b * x)


def expected_m6A_level(x, c, d, e):
    return c * np.exp(-d * (x - e) ** 2)


def combined_function(x, a, b, c, d, e):
    m = expected_m6A_level(x, c, d, e)
    return m + (1 - m) * expected_unconverted_rate(x, a, b)


def fit_motif(x_data, y_data):
    # Convert to plain float64 numpy arrays once.  The model functions call
    # np.exp on x/y, and operating on polars Series triggers a slow
    # __array_ufunc__ conversion on every call (~20x slower).  numpy float64
    # arrays give numerically identical results (same exp on same values) while
    # being far faster.
    x_data = np.asarray(x_data, dtype=float)
    y_data = np.asarray(y_data, dtype=float)

    # Check minimum data requirements
    if len(x_data) < 5:
        raise ValueError(f"Insufficient data points: {len(x_data)} (minimum 5)")
    
    # Initial guesses for a, b in expected_m6A_level
    initial_guesses_m6A = [0.03, 10, 0.4]
    # Bounds for a, b to improve fitting
    bounds_m6A = ([0, 1, 0.25], [0.3, 100, 0.8])

    # Updated initial guesses for a, b in expected_unconverted_rate
    initial_guesses_unconverted = [0.0001, 8]
    # Updated bounds for a, b to better constrain the fit
    bounds_unconverted = ([0, 2], [0.0005, 25])

    # Fit the m6A level using all data points
    params_m6A, _ = curve_fit(
        expected_m6A_level,
        x_data[x_data < 0.5],
        y_data[x_data < 0.5],
        p0=initial_guesses_m6A,
        bounds=bounds_m6A,
        maxfev=1_000,
    )

    # Calculate residuals for unconverted rate fitting
    m6A_level = expected_m6A_level(x_data, *params_m6A)
    y_residual = y_data - m6A_level

    # Fit the unconverted rate using the residuals
    params_unconverted, _ = curve_fit(
        expected_unconverted_rate,
        x_data,
        y_residual,
        p0=initial_guesses_unconverted,
        bounds=bounds_unconverted,
        maxfev=1_000,
    )

    # Use initial fits as prior to fit the combined function again
    combined_initial_guess = [*params_unconverted, *params_m6A]
    bounds_combined = (
        bounds_unconverted[0] + bounds_m6A[0],
        bounds_unconverted[1] + bounds_m6A[1],
    )
    params_combined, _ = curve_fit(
        combined_function,
        x_data,
        y_data,
        p0=combined_initial_guess,
        bounds=bounds_combined,
        maxfev=2_000,
    )

    return params_combined


def calculate_background_fitting(df_sites, libraries, fallback=None):
    library2background = defaultdict(dict)
    library2gcfit = defaultdict(dict)

    for library in libraries:
        logging.info(f"  Calculating background and fitting for {library}")
        df = (
            df_sites.lazy().filter(
                ~(pl.col("Motif3").str.contains("N"))
                & (pl.col(f"Depth_{library}") >= 1)
                & (pl.col(f"Depth_{library}") < 100_000)
            )
            # Sum integer hundredths so parallel reductions and library
            # versions cannot perturb the inputs to nonlinear fitting.
            .select(
                "Motif3",
                GC=(pl.col("GC") * 100).round().cast(pl.Int64),
                Ratio=((pl.col(f"Uncon_{library}") / pl.col(f"Depth_{library}"))
                       * 100).round(mode="half_to_even").cast(pl.Int64),
            )
            .group_by(
                "Motif3",
                GC_bin=pl.when(pl.col("GC") > 80).then(100)
                .when(pl.col("GC") < 20).then(0).otherwise(pl.col("GC")),
            )
            .agg(pl.col("GC").sum(), pl.col("Ratio").sum(), Count=pl.len())
            .with_columns(pl.col("GC", "Ratio") / (pl.col("Count").cast(pl.Int64) * 100))
            .sort("Motif3", "GC")
            .collect()
        )

        for (m,), df2 in df.group_by("Motif3", maintain_order=True):
            df2 = df2.sort("GC").select("GC", "Ratio", "Count")
            x, y, z = df2["GC"], df2["Ratio"], df2["Count"]
            library2background[library][m] = (x, y, z)
            
            # Data quality checks before fitting
            x_list = x.to_list()
            y_list = y.to_list()
            skip_reason = None
            
            if len(x_list) < 5:
                skip_reason = f"insufficient data ({len(x_list)} < 5)"
            else:
                y_array = np.array(y_list)
                y_min, y_max = np.min(y_array), np.max(y_array)
                y_range = y_max - y_min
                y_mean = np.mean(y_array)
                
                if y_range < 1e-10:
                    skip_reason = "no variance in data"
                elif y_mean > 0 and y_range / y_mean < 0.05:
                    skip_reason = "insufficient variation"
                elif len(set(x_list)) < 3:
                    skip_reason = "insufficient unique GC values"
            
            if skip_reason:
                logging.info(f"    Skipping fit for motif {m}: {skip_reason}")
                if fallback is not None:
                    fallback[library].append(m)
                library2gcfit[library][m] = [0.0001, 8, 0.03, 10, 0.4]
                continue
            
            try:
                library2gcfit[library][m] = fit_motif(
                    pl.Series(x_list), pl.Series(y_list)
                )
            except Exception as e:
                logging.warning(f"    Failed to fit motif {m} for {library}: {e}")
                if fallback is not None:
                    fallback[library].append(m)
                library2gcfit[library][m] = [0.0001, 8, 0.03, 10, 0.4]  # Fallback

    return library2background, library2gcfit


def validate_site_vectorized(u, d, b):
    # Most loci fail the depth or fraction gate. Fit only eligible rows.
    p_vals = np.ones_like(d, dtype=float)
    indices = np.flatnonzero(d > MIN_DEPTH)
    if not indices.size:
        return p_vals
    ratio = u[indices] / d[indices]
    background = np.maximum(0.0001, b[indices])
    keep = (ratio >= MIN_RATIO) & (ratio > background)
    indices = indices[keep]
    if not indices.size:
        return p_vals
    u, d, b = u[indices], d[indices], background[keep]

    # Exact one-sided binomial tail, including the observed count.
    p_vals[indices] = betainc(u, d - u + 1, b)
    return p_vals


def adjust_bh(p, family_size):
    """Screened-out depth-eligible sites contribute implicit p=1."""
    q = np.ones_like(p, dtype=float)
    selected = np.flatnonzero(p < 1)
    if not selected.size:
        return q
    if selected.size > family_size:
        raise ValueError("Too few depth-eligible sites for BH correction")
    order = selected[np.argsort(p[selected])]
    scaled = p[order] * family_size / np.arange(1, len(order) + 1)
    q[order] = np.minimum(1, np.minimum.accumulate(scaled[::-1])[::-1])
    return q


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("-i", "--input", required=True, help="Input file")
    ap.add_argument("-o", "--output", required=True, help="Output file")

    args = ap.parse_args()
    input_file = args.input
    output_file = args.output

    logging.info("Reading input file")
    
    # First, peek at the file to get column names for schema overrides
    df_test = pl.read_csv(input_file, separator="\t", has_header=True, n_rows=5)
    
    # Build schema overrides - ensure Depth_* and Uncon_* columns are numeric
    schema_overrides = {"Chrom": pl.Utf8, "GenePos": pl.Utf8, "GeneName": pl.Utf8}
    for col in df_test.columns:
        if col.startswith("Depth_") or col.startswith("Uncon_"):
            schema_overrides[col] = pl.Int64
    
    # Get list of numeric columns to cast
    numeric_cols = [col for col in df_test.columns 
                   if col.startswith("Depth_") or col.startswith("Uncon_")]
    
    df_sites = (
        pl.scan_csv(
            input_file,
            separator="\t",
            has_header=True,
            schema_overrides=schema_overrides,
        )
        .with_columns(
            Motif3=pl.col("Motif")
            .str.slice(14, 3)
            .str.to_uppercase()
            .str.replace("T", "U", n=2),
            # Ten bases on either side, excluding the central trinucleotide.
            GC=(
                pl.concat_str(
                    pl.col("Motif").str.slice(4, 10),
                    pl.col("Motif").str.slice(17, 10),
                ).str.count_matches("[GCgc]") / 20
            ).round(2),
        )
        .filter((pl.col("Strand") != ".") & ~(pl.col("Motif3").str.contains("N")))
        .collect()
    )
    
    # Explicitly cast numeric columns to ensure correct types (handles empty files)
    if numeric_cols:
        df_sites = df_sites.with_columns([
            pl.col(col).cast(pl.Int64) for col in numeric_cols if col in df_sites.columns
        ])

    _samples_with_fto = list(
        set(
            [
                c.removeprefix("Depth_").split("-p-")[0]
                for c in df_sites.columns
                if "-p-" in c and c.startswith("Depth_")
            ]
        )
    )
    if _samples_with_fto:
        df_sites = df_sites.with_columns(
            [
                pl.sum_horizontal(pl.col(f"^Depth_{s}-p-.*$")).alias(f"Depth_{s}-FTO")
                for s in _samples_with_fto
            ]
            + [
                pl.sum_horizontal(pl.col(f"^Uncon_{s}-p-.*$")).alias(f"Uncon_{s}-FTO")
                for s in _samples_with_fto
            ]
        ).drop(pl.selectors.contains("-p-") & pl.selectors.starts_with("Depth_", "Uncon_"))

    libraries = [c.removeprefix("Depth_") for c in df_sites.columns if "Depth_" in c]
    
    audit = {"eligible": len(df_sites), "depth": 0, "fraction": 0, "kept": 0,
             "min_depth": MIN_DEPTH, "min_ratio": MIN_RATIO}

    def write_audit():
        with open(output_file + ".audit.json", "w") as f:
            json.dump(audit, f)

    q_output = output_file.removesuffix(".tsv") + ".q05.tsv"
    if not libraries or df_sites.is_empty():
        audit.update(tested=dict.fromkeys(libraries, 0), significant=0,
                     bh_by_library=dict.fromkeys(libraries, 0), fallback_motifs={})
        empty = df_sites.head(0).with_columns([
            pl.lit(None, dtype=pl.Boolean if key == "Fitted" else pl.Float64).alias(f"{key}_{lib}")
            for lib in libraries for key in ("Background", "Ratio", "p", "Fitted", "q")
        ])
        for dest in (output_file, q_output):
            empty.write_csv(dest, separator="\t")
        write_audit()
        exit(0)

    logging.info(f"Processing {len(df_sites)} sites for libraries: {libraries}")
    logging.info("Calculating background and fitting")
    fallback = {lib: [] for lib in libraries}
    library2background, library2gcfit = calculate_background_fitting(df_sites, libraries, fallback)
    audit["fallback_motifs"] = fallback
    
    pickle.dump(
        library2background, open(args.output.removesuffix(".tsv") + ".background.pkl", "wb")
    )
    pickle.dump(library2gcfit, open(args.output.removesuffix(".tsv") + ".params.pkl", "wb"))
    
    df_ft = pl.DataFrame(
        [
            (f"Background_{k}", m, round(i, 2), np.clip(expected_unconverted_rate(i, *v2[:2]), 0.0001, 1.0))
            for i in np.arange(0, 1.01, 0.01) # More fine-grained GC
            for k, v in library2gcfit.items()
            for m, v2 in v.items()
        ],
        orient="row",
        schema={
            "library": pl.String,
            "Motif3": pl.String,
            "GC": pl.Float64,
            "bg": pl.Float64,
        },
    ).pivot(index=["Motif3", "GC"], on="library", values="bg")

    logging.info("Combining background statistics and validating sites")
    deep = [pl.col(f"Depth_{lib}") > MIN_DEPTH for lib in libraries]
    supported = [
        ok & (pl.col(f"Uncon_{lib}") / pl.col(f"Depth_{lib}") >= MIN_RATIO)
        for ok, lib in zip(deep, libraries)
    ]
    candidates = pl.any_horizontal(supported)
    audit["depth"] = df_sites.select(pl.any_horizontal(deep).sum()).item()
    family = {lib: df_sites.select(ok.sum()).item() for lib, ok in zip(libraries, deep)}
    audit.update(tested=family, significant=0, bh_by_library={})
    df_sites = df_sites.filter(candidates).join(
        df_ft, on=["Motif3", "GC"], how="left", maintain_order="left"
    )
    audit["fraction"] = len(df_sites)
    for lib in libraries:
        bg = f"Background_{lib}"
        if bg not in df_sites.columns:
            df_sites = df_sites.with_columns(pl.lit(None, dtype=pl.Float64).alias(bg))
        u = df_sites[f"Uncon_{lib}"].to_numpy()
        d = df_sites[f"Depth_{lib}"].to_numpy()
        b = df_sites[bg].to_numpy()
        valid = (d > MIN_DEPTH) & np.isfinite(b) & np.isfinite(u)
        if np.any(valid & ((u < 0) | (u > d))):
            raise ValueError(f"Invalid unconverted count for {lib}")
        p = validate_site_vectorized(u, d, b)
        fitted = ~df_sites["Motif3"].is_in(fallback[lib]).to_numpy() & np.isfinite(b)
        q = adjust_bh(np.where(fitted, p, 1.), family[lib])
        q[~fitted] = np.nan
        audit["bh_by_library"][lib] = int((q <= 0.05).sum())
        p[~valid] = np.nan
        q[~valid] = np.nan
        df_sites = df_sites.with_columns(
            (pl.col(f"Uncon_{lib}") / pl.col(f"Depth_{lib}").replace(0, None)).alias(f"Ratio_{lib}"),
            pl.Series(f"p_{lib}", p, nan_to_null=True),
            pl.Series(f"Fitted_{lib}", fitted),
            pl.Series(f"q_{lib}", q, nan_to_null=True),
        )
    retained = df_sites.filter(pl.any_horizontal([pl.col(f"p_{lib}") < 1 for lib in libraries]))
    audit["kept"] = len(retained)
    hits = retained.filter(pl.any_horizontal([pl.col(f"q_{lib}") <= 0.05 for lib in libraries]))
    audit["significant"] = len(hits)
    hits.write_csv(q_output, separator="\t")
    retained.write_csv(output_file, separator="\t")
    write_audit()
    logging.info("Filtering complete")
