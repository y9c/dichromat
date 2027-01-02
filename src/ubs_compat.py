"""Replay the m5c-ubsseq site caller on archived four-way count tables."""

import argparse
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import polars as pl
import yaml
from scipy.special import betainc

KEY = ["ref", "pos", "strand"]


def counts(path):
    df = pl.read_ipc(path, memory_map=False)
    if df.select(KEY).is_duplicated().any():
        raise ValueError(f"Duplicate genomic key in {path}")
    columns = {}
    for view in ("filtered", "unfiltered"):
        for kind in ("uniq", "multi"):
            for state in ("converted", "unconverted"):
                name = f"{state}BaseCount_{view}_{kind}"
                if (
                    not df.schema[name].is_integer()
                    or df[name].null_count()
                    or (df[name] < 0).any()
                ):
                    raise ValueError(f"Invalid {name} in {path}")
                columns[state, view, kind] = pl.col(name).cast(pl.Int64)

    def total(view, kinds=("uniq", "multi")):
        return pl.sum_horizontal(
            [c for (_, v, k), c in columns.items() if v == view and k in kinds]
        )

    return df.select(
        *KEY,
        u=columns["unconverted", "filtered", "uniq"],
        d=total("filtered", ("uniq",)),
        raw=total("unfiltered"),
        multi=total("unfiltered", ("multi",)),
        kept=total("filtered"),
    )


def mask(paths):
    combined = pl.concat([counts(path) for path in paths]).group_by(KEY).sum()
    u, d, raw = pl.col("u"), pl.col("d"), pl.col("raw")
    return combined.filter(
        (d >= 20)
        & (u >= 3)
        & (u / d >= 0.02)
        & (raw > 0)
        & (1 - pl.col("kept") / raw < 0.5)
        & (pl.col("multi") / raw < 0.2)
    ).select(KEY)


def call(table, selected):
    sites = table.select(*KEY, "u", "d").with_columns(ur=pl.col("u") / pl.col("d"))
    bg = sites.join(selected, on=KEY, how="anti").filter(pl.col("d") > 0)["ur"].mean()
    if bg is None:
        raise ValueError("No positive-depth sites outside the candidate mask")
    hits = selected.join(sites, on=KEY, how="left").with_columns(
        pl.col("u", "d").fill_null(0)
    )
    # P(X >= u) = I_bg(u, d-u+1) for u > 0. Zero support has tail 1.
    u, d = hits["u"].to_numpy(), hits["d"].to_numpy()
    p = np.ones(len(u))
    positive = u > 0
    p[positive] = betainc(u[positive], (d - u)[positive] + 1, bg)
    return bg, hits.with_columns(pl.Series("pval", p)).with_columns(
        passed=(pl.col("pval") < 0.001)
        & (pl.col("u") >= 2)
        & (pl.col("d") >= 10)
        & (pl.col("ur") > 0.02)
    ).sort(KEY)


def replay(samples, source, output, refs):
    groups = defaultdict(list)
    for name, s in samples.items():
        if not isinstance(name, str) or not name or Path(name).name != name:
            raise ValueError("Expected a simple sample name")
        if s.get("treated", True):
            groups[s.get("group", name)].append(name)
    if not groups:
        raise ValueError("Expected a treated sample")
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as tmp:
        dest = Path(tmp) / "detected_sites"
        for item in ("prefilter", "background", "filtered"):
            (dest / item).mkdir(parents=True)
        for ref in refs:
            paths = {name: source / f"{name}.{ref}.arrow" for name in samples}
            selected = (
                pl.concat(
                    [mask([paths[n] for n in group]) for group in groups.values()]
                )
                .unique()
                .sort(KEY)
            )
            selected.write_csv(
                dest / "prefilter" / f"{ref}.tsv", separator="\t", include_header=False
            )
            for name, path in paths.items():
                bg, results = call(counts(path), selected)
                (dest / "background" / f"{name}.{ref}.tsv").write_text(f"{bg}\n")
                results.write_csv(
                    dest / "filtered" / f"{name}.{ref}.tsv", separator="\t"
                )
        dest.rename(output)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("config", type=Path)
    ap.add_argument("counts", type=Path)
    ap.add_argument("output", type=Path)
    ap.add_argument(
        "--refs", nargs="+", choices=["genes", "genome"], default=["genes", "genome"]
    )
    args = ap.parse_args()
    replay(
        yaml.safe_load(args.config.read_text())["samples"],
        args.counts,
        args.output,
        args.refs,
    )
