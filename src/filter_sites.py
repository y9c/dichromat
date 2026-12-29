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

import numpy as np
import polars as pl
from scipy.special import betainc, betaln, gammaln

MIN_DEPTH = 10
MIN_SUPPORT = 2
GC_BINS = 21


def beta_tail(x, n, mu, rho):
    """Sum P(X >= x) directly. Bound remaining mass by a geometric series."""
    k = 1 / rho - 1
    a = mu * k
    b = (1 - mu) * k
    log_comb = gammaln(n + 1) - gammaln(x + 1) - gammaln(n - x + 1)
    term = np.exp(log_comb + betaln(x + a, n - x + b) - betaln(a, b))
    result = term.copy()
    active = np.flatnonzero(x < n)
    for j in range(512):
        if not active.size:
            break
        y = x[active] + j
        left = n[active] - y
        first = (y + a[active]) / (y + 1)
        second = left / (left + b[active] - 1)
        # For b>=1, second decreases and first never exceeds max(first,1).
        bound = np.maximum(first, 1) * second
        keep = (term[active] * bound > 1e-12 * result[active] * (1 - bound)) | (
            bound >= 1
        )
        active = active[keep]
        term[active] *= (first * second)[keep]
        result[active] += term[active]
        active = active[left[keep] > 1]
    if active.size:
        from scipy.stats import betabinom

        result[active] = betabinom.cdf(
            n[active] - x[active], n[active], b[active], a[active]
        )
    return np.minimum(result, 1.0)


def fit_counts(u, d, group, size):
    """Robust empirical null, with partial pooling across motifs and GC bins."""
    if len(d) < 100 or np.minimum(d, 200).sum() < 1000:
        return None

    def total(x):
        return np.bincount(group, weights=x, minlength=size).reshape(-1, GC_BINS)

    # Limit individual leverage without discarding evidence at deep positions.
    w = np.minimum(1.0, 200 / d)
    prior = (np.dot(w, u) + 0.5) / (np.dot(w, d) + 1)
    background = np.full(size, prior)
    rho = 0.0
    for _ in range(8):
        last_rho = rho
        p = background[group]
        # Exclude upper-tail contamination, retaining ordinary sampling noise.
        retain = (u == 0) | (betainc(np.maximum(u, 1), d - u + 1, p) >= 1e-4)
        if rho > 1e-8:
            tail = ~retain
            retain[tail] = beta_tail(u[tail], d[tail], p[tail], rho) >= 1e-4
        a = total(w * u * retain)
        n = total(w * d * retain)
        pooled = (a.sum() + 0.5) / (n.sum() + 1)
        # Prior mass equivalent to 25 expected null observations.
        strength = 25 / pooled
        motif = (a.sum(1, keepdims=True) + strength * pooled) / (
            n.sum(1, keepdims=True) + strength
        )
        # Symmetric local smoothing does not impose a direction on GC.
        dist = np.subtract.outer(np.arange(GC_BINS), np.arange(GC_BINS))
        kernel = np.exp(-0.5 * dist**2)
        support = n @ kernel
        field = (a @ kernel + strength * motif) / (support + strength)
        delta = np.max(np.abs(background - field.ravel()))
        background = field.ravel()
        # Excess factorial variance after accounting for binomial sampling.
        p = background[group]
        mask = retain & (d > 1)
        num = (u - d * p) ** 2 - u * (1 - p) ** 2 - (d - u) * p**2
        den = d * (d - 1) * p * (1 - p)
        weight = w * w * mask
        rho = np.clip(np.dot(weight, num) / max(1.0, np.dot(weight, den)), 0.0, 0.99)
        if delta < 1e-9 and abs(last_rho - rho) < 1e-9:
            break
    if n.sum() < 1000 or retain.sum() < 100:
        return None
    return field, support, pooled, float(rho)


def calculate_background_fitting(df_sites, libraries, fallback=None):
    estimates = {}
    if fallback is None:
        fallback = {}
    labels = sorted(df_sites["Motif3"].unique().to_list())
    ix = (
        df_sites["Motif3"]
        .cast(pl.Enum(labels))
        .to_physical()
        .to_numpy()
        .astype(np.int64)
    )
    gc = np.rint(df_sites["GC"].to_numpy() * 20).astype(int)
    for lib in libraries:
        u = df_sites[f"Uncon_{lib}"].fill_null(0).to_numpy().astype(float)
        d = df_sites[f"Depth_{lib}"].fill_null(0).to_numpy().astype(float)
        if (
            np.any((u < 0) | (u > d) | (d < 0))
            or df_sites.select(
                ((pl.col(f"Depth_{lib}") > 0) & pl.col(f"Uncon_{lib}").is_null()).any()
            ).item()
        ):
            raise ValueError(f"Invalid counts for {lib}")
        valid = d > 0
        fit = fit_counts(
            u[valid], d[valid], (ix * GC_BINS + gc)[valid], len(labels) * GC_BINS
        )
        if fit is None:
            fallback[lib] = labels.copy()
            estimates[lib] = {}
            continue
        field, support, pooled, rho = fit
        estimates[lib] = dict(
            pooled=pooled,
            rho=rho,
            background=dict(zip(labels, field.tolist())),
            support=dict(zip(labels, support.tolist())),
        )
    return estimates


def validate_site_vectorized(u, d, b, rho=0.0):
    p = np.ones(len(d))
    eligible = (d > MIN_DEPTH) & (u >= MIN_SUPPORT) & (u > d * b) & np.isfinite(b)
    i = np.flatnonzero(eligible)
    if not i.size:
        return p
    x, n, mu = u[i], d[i], b[i]
    if rho < 1e-8:
        p[i] = betainc(x, n - x + 1, np.maximum(mu, 1e-12))
    else:
        p[i] = beta_tail(x, n, mu, rho)
    if not np.isfinite(p).all():
        raise ValueError("Non-finite tail probability")
    return np.clip(p, 0.0, 1.0)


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


def combine_partitions(frame):
    """Combine partition counts in input order using exact sample names."""
    groups = {}
    for column in frame.columns:
        if column.startswith("Depth_"):
            sample = column[6:]
            if "Uncon_" + sample not in frame.columns:
                raise ValueError(f"Missing unconverted count for {sample}")
            if "-p-" in sample:
                groups.setdefault(sample.split("-p-", 1)[0], []).append(sample)
        elif column.startswith("Uncon_") and "Depth_" + column[6:] not in frame.columns:
            raise ValueError(f"Missing depth for {column[6:]}")
    if not groups:
        return frame
    sums, parts = [], []
    for sample, ids in groups.items():
        for prefix in ("Depth_", "Uncon_"):
            dest = prefix + sample + "-FTO"
            if dest in frame.columns:
                raise ValueError(f"Duplicate aggregate {dest}")
            cols = [prefix + x for x in ids]
            sums.append(pl.sum_horizontal(cols).alias(dest))
            parts.extend(cols)
    return frame.with_columns(sums).drop(parts)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("-i", "--input", required=True, help="Input file")
    ap.add_argument("-o", "--output", required=True, help="Output file")

    args = ap.parse_args()
    input_file = args.input
    output_file = args.output

    logging.info("Reading input file")

    columns = (
        pl.scan_csv(input_file, separator="\t", infer_schema_length=0)
        .collect_schema()
        .names()
    )

    # Build schema overrides - ensure Depth_* and Uncon_* columns are numeric
    schema_overrides = {"Chrom": pl.Utf8, "GenePos": pl.Utf8, "GeneName": pl.Utf8}
    for col in columns:
        if col.startswith("Depth_") or col.startswith("Uncon_"):
            schema_overrides[col] = pl.Int64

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
                ).str.count_matches("[GCgc]")
                / 20
            ).round(2),
        )
        .filter(
            (pl.col("Strand") != ".") & pl.col("Motif3").str.contains("^[ACGU]{3}$")
        )
        .collect()
    )

    df_sites = combine_partitions(df_sites)
    libraries = [
        c.removeprefix("Depth_") for c in df_sites.columns if c.startswith("Depth_")
    ]

    audit = {
        "eligible": len(df_sites),
        "depth": 0,
        "fraction": 0,
        "kept": 0,
        "min_depth": MIN_DEPTH,
        "min_support": MIN_SUPPORT,
    }

    def write_audit():
        with open(output_file + ".audit.json", "w") as f:
            json.dump(audit, f)

    q_output = output_file.removesuffix(".tsv") + ".q05.tsv"
    model_path = output_file.removesuffix(".tsv") + ".background.json"
    if not libraries or df_sites.is_empty():
        with open(model_path, "w") as f:
            json.dump({}, f)

        audit.update(
            tested=dict.fromkeys(libraries, 0),
            significant=0,
            bh_by_library=dict.fromkeys(libraries, 0),
            fallback_motifs={},
        )
        empty = df_sites.head(0).with_columns(
            [
                pl.lit(None, dtype=pl.Boolean if key == "Fitted" else pl.Float64).alias(
                    f"{key}_{lib}"
                )
                for lib in libraries
                for key in ("Background", "Ratio", "p", "Fitted", "q")
            ]
        )
        for dest in (output_file, q_output):
            empty.write_csv(dest, separator="\t")
        write_audit()
        exit(0)

    logging.info(f"Processing {len(df_sites)} sites for libraries: {libraries}")
    logging.info("Calculating background and fitting")
    fallback = {lib: [] for lib in libraries}
    models = calculate_background_fitting(df_sites, libraries, fallback)
    audit["fallback_motifs"] = fallback

    audit["model"] = {
        k: {name: m[name] for name in ("pooled", "rho") if name in m}
        for k, m in models.items()
    }
    with open(model_path, "w") as f:
        json.dump(models, f, allow_nan=False)
    df_ft = pl.DataFrame(
        {"Motif3": sorted(df_sites["Motif3"].unique().to_list())}
    ).join(pl.DataFrame({"GC": [i / 20 for i in range(21)]}), how="cross")
    for lib, model in models.items():
        lookup = model.get("background", {})
        df_ft = df_ft.with_columns(
            pl.Series(
                f"Background_{lib}",
                [
                    lookup[m][round(gc * 20)] if m in lookup else None
                    for m, gc in df_ft.select("Motif3", "GC").iter_rows()
                ],
                dtype=pl.Float64,
            )
        )
    logging.info("Combining background statistics and validating sites")
    deep = [pl.col(f"Depth_{lib}") > MIN_DEPTH for lib in libraries]
    supported = [
        ok & (pl.col(f"Uncon_{lib}") >= MIN_SUPPORT) for ok, lib in zip(deep, libraries)
    ]
    candidates = pl.any_horizontal(supported)
    audit["depth"] = df_sites.select(pl.any_horizontal(deep).sum()).item()
    family = df_sites.select(
        ok.sum().alias(lib) for lib, ok in zip(libraries, deep)
    ).row(0, named=True)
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
        p = validate_site_vectorized(u, d, b, models[lib].get("rho", 0.0))
        fitted = ~df_sites["Motif3"].is_in(fallback[lib]).to_numpy() & np.isfinite(b)
        q = adjust_bh(np.where(fitted, p, 1.0), family[lib])
        q[~fitted] = np.nan
        audit["bh_by_library"][lib] = int((q <= 0.05).sum())
        p[~valid] = np.nan
        q[~valid] = np.nan
        df_sites = df_sites.with_columns(
            (pl.col(f"Uncon_{lib}") / pl.col(f"Depth_{lib}").replace(0, None)).alias(
                f"Ratio_{lib}"
            ),
            pl.Series(f"p_{lib}", p, nan_to_null=True),
            pl.Series(f"Fitted_{lib}", fitted),
            pl.Series(f"q_{lib}", q, nan_to_null=True),
        )
    # Candidate reporting is separate from the full BH family.
    retained = df_sites.filter(
        pl.any_horizontal(
            [
                (pl.col(f"Depth_{lib}") > MIN_DEPTH)
                & ((pl.col(f"p_{lib}") <= 0.05) | (pl.col(f"Ratio_{lib}") >= 0.1))
                for lib in libraries
            ]
        )
    )
    audit["kept"] = len(retained)
    hits = retained.filter(
        pl.any_horizontal([pl.col(f"q_{lib}") <= 0.05 for lib in libraries])
    )
    audit["significant"] = len(hits)
    hits.write_csv(q_output, separator="\t")
    retained.write_csv(output_file, separator="\t")
    write_audit()
    logging.info("Filtering complete")
