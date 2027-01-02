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


def profiles(spec, libraries):
    """Resolve post-merge sample names. Controls cannot also be targets."""
    if not isinstance(spec, dict) or not spec.keys() <= set(libraries):
        raise ValueError("site_models must map existing library names to profiles")
    controls = set()
    result = {}
    for name, entry in spec.items():
        if isinstance(entry, str):
            entry = {"assay": entry}
        if not isinstance(entry, dict) or entry.keys() - {"assay", "ivt"}:
            raise ValueError(f"Invalid site model for {name}")
        assay = entry.get("assay")
        if assay not in ("etam", "cam", "glori", "generic"):
            raise ValueError(f"Unknown site assay for {name}")
        if "ivt" in entry:
            ctrl = entry["ivt"]
            if (
                not isinstance(ctrl, str)
                or assay != "etam"
                or ctrl not in libraries
                or ctrl in spec
            ):
                raise ValueError(f"Invalid IVT control for {name}")
            controls.add(ctrl)
        result[name] = entry
    return {
        k: result.get(k, {"assay": "generic"}) for k in libraries if k not in controls
    }, controls


def paired_null(sites, name, ctrl):
    """Calibrate excess retention against cross-library variation on the angular scale."""
    from scipy.special import ndtr

    u, d, a, n = [
        sites[p + k].fill_null(0).to_numpy().astype(float)
        for k in (name, ctrl)
        for p in ("Uncon_", "Depth_")
    ]
    ok = (d > MIN_DEPTH) & (n > MIN_DEPTH)

    def angle(x, y):
        return 2 * np.arcsin(np.sqrt((x + 0.375) / (y + 0.75)))

    delta = angle(u, d) - angle(a, n)
    # Sampling error and empirical between-library spread both limit precision.
    se = np.sqrt(1 / (d + 0.5) + 1 / (n + 0.5))
    out = np.ones(len(d))
    if ok.sum() < 100:
        return out
    motifs = sites["Motif3"].to_numpy()
    gc = sites["GC"].to_numpy()
    _, groups = np.unique(motifs, return_inverse=True)
    groups = groups * 3 + np.digitize(gc, [0.45, 0.6])
    groups = groups * 4 + np.digitize(1 / se**2, [25, 100, 400])

    def estimate(mask):
        med = np.median(delta[mask])
        scale = np.quantile((delta[mask] - med) / se[mask], 0.90) / 1.28155
        return (
            max(0, med),
            max(1, scale),
            np.quantile(delta[mask] - med, 0.90) / 1.28155,
        )

    pooled = estimate(ok)
    indices = np.flatnonzero(ok)
    order = indices[np.argsort(groups[indices], kind="stable")]
    for m in np.split(order, np.flatnonzero(np.diff(groups[order])) + 1):
        shift, scale, absolute = estimate(m) if len(m) >= 200 else pooled
        scale = max(scale, pooled[1])
        out[m] = ndtr((shift - delta[m]) / (np.maximum(scale * se[m], absolute)))
    return out


def library_guard(sites, name, assay, model):
    """Return per-row conservative floors, without consulting simulation labels."""
    if not model or assay == "generic":
        return None
    u = sites["Uncon_" + name].fill_null(0).to_numpy().astype(float)
    d = sites["Depth_" + name].fill_null(0).to_numpy().astype(float)
    _, labels = np.unique(sites["Motif3"].to_numpy(), return_inverse=True)
    groups = labels * GC_BINS + np.rint(sites["GC"].to_numpy() * 20).astype(int)
    size = len(model["background"]) * GC_BINS
    block = (
        sites.select(
            pl.struct(
                pl.col("Chrom"), ((pl.col("Pos") - 1) // 250000).alias("bin")
            ).rank("dense")
        )
        .to_series()
        .to_numpy()
        .astype(np.int64)
        - 1
    )
    floor = np.zeros(len(d))
    if assay == "etam":
        # A site cannot inform its own out-of-block motif and GC estimate.
        folds = block % 5
        for j in np.unique(folds):
            fit = (folds != j) & (d > 0)
            held = folds == j
            result = fit_counts(u[fit], d[fit], groups[fit], size)
            if result is not None:
                floor[held] = result[0].ravel()[groups[held]]
    elif assay == "glori":
        # Pool across neighbouring GC bins by fitting a second, motif-only null.
        valid = d > 0
        result = fit_counts(u[valid], d[valid], labels[valid] * GC_BINS + 10, size)
        if result is not None:
            floor = result[0][labels, 10]
    elif assay == "cam":
        # Estimate local excess retention excluding both strands of the focal locus.
        locus = (
            sites.select(pl.struct("Chrom", "Pos").rank("dense"))
            .to_series()
            .to_numpy()
            .astype(np.int64)
            - 1
        )

        def others(x):
            return np.maximum(
                0,
                np.bincount(block, weights=x)[block]
                - np.bincount(locus, weights=x)[locus],
            )

        w = np.minimum(d, 200.0)
        n = others(w)
        k = others(w * np.minimum(0.1, u / np.maximum(1, d)))
        b = np.array(list(model["background"].values())).ravel()[groups]
        prior = 25 / b
        local = (k + 25) / (n + prior)
        var = others(w * w * (1 + model["rho"] * (d - 1)) / np.maximum(d, 1))
        floor = np.maximum(
            0, local - 2 * np.sqrt(local * (1 - local) * var) / (n + prior)
        )
    return floor


def matched_tail(u, d, a, n):
    """One-sided Fisher test against a matched IVT. Sparse controls cannot pass."""
    from scipy.stats import hypergeom

    valid = (d > MIN_DEPTH) & (n > MIN_DEPTH) & (u >= MIN_SUPPORT) & (u * n > a * d)
    p = np.ones(len(d))
    if np.any(valid):
        x, y, z, t = (v[valid].astype(np.int64) for v in (u, d, a, n))
        p[valid] = hypergeom.sf(x - 1, y + t, x + z, y)
    return p


def adaptive_family(frame, lib):
    """Count all eligible sites, including those screened before tail testing."""
    return frame.filter(pl.col(f"Depth_{lib}") > MIN_DEPTH).group_by(
        "Motif3", (pl.col("Pos") // 100000 % 5).alias("fold")
    ).len()


def adaptive_scores(frame, p, family):
    """Estimate motif weights outside held-out 100 kb blocks, then run weighted BH."""
    motifs = sorted(family["Motif3"].unique().to_list())
    count = np.zeros((5, len(motifs)))
    for motif, fold, size in family.iter_rows():
        count[fold, motifs.index(motif)] = size
    if not motifs:
        return np.ones_like(p), np.ones_like(p)
    block = frame["Pos"].to_numpy() // 100000 % 5
    group = frame["Motif3"].replace_strict(
        dict(zip(motifs, range(len(motifs)))), default=0, return_dtype=pl.Int64
    ).to_numpy()
    signal = np.zeros_like(count)
    np.add.at(signal, (block, group), p <= 1e-6)
    train = count.sum(axis=0) - count
    strong = signal.sum(axis=0) - signal
    # Shrink sparse motifs toward the training frequency with two prior events.
    pooled = (strong.sum(axis=1, keepdims=True) + 1) / (train.sum(axis=1, keepdims=True) + 2)
    rate = (strong + 2) / (train + 2 / pooled)
    mass = (rate * count).sum(axis=1, keepdims=True)
    weights = rate * count.sum(axis=1, keepdims=True) / np.where(mass > 0, mass, 1)
    w = weights[block, group]
    scaled = np.divide(p, w, out=np.ones_like(p), where=(w > 0) & (p < 1))
    return adjust_bh(scaled, int(count.sum())), w


def priority_sites(hits, libraries):
    """Rank validation candidates without refitting or changing the BH family."""
    if not libraries:
        return hits.head(0)
    flags = []
    for lib in libraries:
        a, n, q = (pl.col(f"{key}_{lib}") for key in ("Uncon", "Depth", "q"))
        flags.append(
            ((q >= 0) & (q < 0.005) & (n >= 15) & (a >= 5) & (10 * a >= n))
            .fill_null(False).alias(f"Priority_{lib}")
        )
    return hits.with_columns(flags).filter(
        pl.any_horizontal([pl.col(f"Priority_{lib}") for lib in libraries])
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("-i", "--input", required=True, help="Input file")
    ap.add_argument("-o", "--output", required=True, help="Output file")

    ap.add_argument(
        "--site-models",
        type=json.loads,
        default={},
        help="Per-library assay and optional matched IVT in JSON",
    )
    ap.add_argument("--priority", action="store_true",
                    help="Also emit the A-based validation shortlist")
    ap.add_argument("--adaptive", action="store_true",
                    help="Write experimental cross-fitted motif scores separately")
    ap.add_argument("--adaptive-q", type=float, default=None,
                    help="Weighted BH threshold for --adaptive (default 0.01)")
    args = ap.parse_args()
    if args.adaptive_q is not None and (not args.adaptive or not 0 < args.adaptive_q < 1):
        ap.error("--adaptive-q requires --adaptive and a value between zero and one")
    if args.adaptive_q is None:
        args.adaptive_q = 0.01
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

    spec, controls = profiles(args.site_models, libraries)
    libraries = list(spec)
    for ctrl in controls:
        u = df_sites["Uncon_" + ctrl].fill_null(0)
        n = df_sites["Depth_" + ctrl].fill_null(0)
        if ((u < 0) | (u > n) | (df_sites["Uncon_" + ctrl].is_null() & (n > 0))).any():
            raise ValueError(f"Invalid IVT counts for {ctrl}")
    control_cols = [p + c for c in controls for p in ("Depth_", "Uncon_")]
    audit = {
        "site_models": spec,
        "controls": sorted(controls),
        "guarded": {},
        "eligible": len(df_sites),
        "depth": 0,
        "fraction": 0,
        "kept": 0,
        "min_depth": MIN_DEPTH,
        "min_support": MIN_SUPPORT,
    }

    def write_priority(hits):
        if args.priority:
            short = priority_sites(hits, libraries)
            short.write_csv(output_file.removesuffix(".tsv") + ".priority.tsv", separator="\t")
            audit["priority"] = len(short)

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
        empty = (
            df_sites.drop(control_cols)
            .head(0)
            .with_columns(
                [
                    pl.lit(
                        None, dtype=pl.Boolean if key == "Fitted" else pl.Float64
                    ).alias(f"{key}_{lib}")
                    for lib in libraries
                    for key in ("Background", "Ratio", "p", "Fitted", "q")
                ]
            )
        )
        for dest in (output_file, q_output):
            empty.write_csv(dest, separator="\t")
        if args.adaptive:
            audit["adaptive_q"] = args.adaptive_q
            audit["adaptive"] = 0
            empty.with_columns([
                pl.lit(None, dtype=pl.Float64).alias(f"{key}_{lib}")
                for lib in libraries for key in ("WeightedQ", "Weight")
            ]).write_csv(output_file.removesuffix(".tsv") + ".adaptive.tsv", separator="\t")
        write_priority(empty)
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
    families = {lib: adaptive_family(df_sites, lib) for lib in libraries} if args.adaptive else {}
    scores = []
    paired = {}
    floors = {}
    for lib in libraries:
        if "ivt" in spec[lib]:
            paired[lib] = paired_null(df_sites, lib, spec[lib]["ivt"])[
                df_sites.select(candidates).to_series().to_numpy()
            ]
            continue
        floor = library_guard(df_sites, lib, spec[lib]["assay"], models[lib])
        if floor is not None:
            floors[lib] = (
                pl.Series(floor)
                .filter(df_sites.select(candidates).to_series())
                .to_numpy()
            )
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
        if lib in floors:
            audit["guarded"][lib] = int(np.sum(floors[lib] > b))
            b = np.maximum(b, floors[lib])
            df_sites = df_sites.with_columns(pl.Series(bg, b, nan_to_null=True))
        valid = (d > MIN_DEPTH) & np.isfinite(b) & np.isfinite(u)
        if np.any(valid & ((u < 0) | (u > d))):
            raise ValueError(f"Invalid unconverted count for {lib}")
        p = validate_site_vectorized(u, d, b, models[lib].get("rho", 0.0))
        if "ivt" in spec[lib]:
            ctrl = spec[lib]["ivt"]
            a = df_sites["Uncon_" + ctrl].fill_null(0).to_numpy()
            n = df_sites["Depth_" + ctrl].fill_null(0).to_numpy()
            p = np.maximum(paired[lib], matched_tail(u, d, a, n))
            valid &= n > MIN_DEPTH
        fitted = ~df_sites["Motif3"].is_in(fallback[lib]).to_numpy() & np.isfinite(b)
        q = adjust_bh(np.where(fitted, p, 1.0), family[lib])
        if args.adaptive:
            score, weight = adaptive_scores(df_sites, np.where(valid & fitted, p, 1.0), families[lib])
            scores.extend([pl.Series(f"WeightedQ_{lib}", score), pl.Series(f"Weight_{lib}", weight)])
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
    df_sites = df_sites.drop(control_cols)
    if args.adaptive:
        selected = df_sites.with_columns(scores).filter(pl.any_horizontal([
            pl.col(f"WeightedQ_{lib}") <= args.adaptive_q for lib in libraries
        ]))
        audit["adaptive_q"] = args.adaptive_q
        audit["adaptive"] = len(selected)
        selected.write_csv(output_file.removesuffix(".tsv") + ".adaptive.tsv", separator="\t")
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
    write_priority(hits)
    hits.write_csv(q_output, separator="\t")
    retained.write_csv(output_file, separator="\t")
    write_audit()
    logging.info("Filtering complete")
