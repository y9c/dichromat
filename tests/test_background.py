"""Check null calibration, sparse groups, tail probabilities and library isolation."""

import numpy as np
import polars as pl

from src.filter_sites import calculate_background_fitting, validate_site_vectorized


def test_background():
    from scipy.stats import betabinom

    rng = np.random.default_rng(23)
    size = 20000
    d = rng.integers(11, 300, size)
    gc = rng.integers(0, 21, size) / 20
    for rho in [0.0, 0.02]:
        rate = rng.beta(0.49, 48.51, size) if rho else 0.01
        u = rng.binomial(d, rate)
        sites = pl.DataFrame(
            {
                "Motif3": ["GAC"] * (size - 1) + ["AAC"],
                "GC": gc,
                "Uncon_a": u,
                "Depth_a": d,
            }
        )
        model = calculate_background_fitting(sites, ["a"])["a"]
        assert abs(model["pooled"] - 0.01) < 0.001
        assert abs(model["rho"] - rho) < 0.004
        assert np.min(model["background"]["AAC"]) > 0.005
        b = np.array(
            [model["background"][m][round(g * 20)] for m, g in zip(sites["Motif3"], gc)]
        )
        assert (validate_site_vectorized(u, d, b, model["rho"]) < 0.001).sum() < 45
    x = np.array([3, 12, 20])
    n = np.array([15, 200, 20])
    probs = validate_site_vectorized(x, n, np.full(3, 0.01), 0.02)
    expected = [
        betabinom.pmf(np.arange(a, z + 1), z, 0.49, 48.51).sum() for a, z in zip(x, n)
    ]
    np.testing.assert_allclose(probs, expected, rtol=1e-9)
    assert calculate_background_fitting(sites.head(4), ["a"])["a"] == {}
    bad = sites.with_columns(pl.lit(-1).alias("Uncon_a"))
    with np.testing.assert_raises(ValueError):
        calculate_background_fitting(bad, ["a"])


def test_sparse_site_probabilities():
    from scipy.stats import binomtest, false_discovery_control
    from src.filter_sites import adjust_bh, validate_site_vectorized

    d = np.array([0, 10, 11, 50, 100, 20, 20])
    u = np.array([0, 10, 10, 0, 50, 1, 19])
    b = np.array([0.0, 0.1, 0.1, 0.3, 0.5, 0.5, 0.01])
    expected = np.ones(len(d))
    for i in (2, 6):
        expected[i] = binomtest(u[i], d[i], b[i], alternative="greater").pvalue
    p = np.array([0.02, 0.01, 0.01, 0.9, 1.0])
    np.testing.assert_allclose(
        adjust_bh(p, 20), false_discovery_control(np.r_[p, np.ones(15)])[:5]
    )
    np.testing.assert_allclose(validate_site_vectorized(u, d, b), expected, rtol=1e-13)
    np.testing.assert_array_equal(
        validate_site_vectorized(u[:2], d[:2], b[:2]), [1.0, 1.0]
    )


def test_multilibrary_gate():
    import json
    import subprocess
    import sys
    import tempfile
    from pathlib import Path

    script = Path(__file__).resolve().parents[1] / "src/filter_sites.py"
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "sites.tsv"
        out = Path(tmp) / "filtered.tsv"
        for include in (False, True):
            rows = [(0, 20, 9, 10), (0, 0, 0, 0)]
            if include:
                rows.append((10, 100, 0, 0))
            with path.open("w") as f:
                print(
                    "Chrom\tPos\tStrand\tMotif\tUncon_a\tDepth_a\tUncon_b\tDepth_b",
                    file=f,
                )
                for i, row in enumerate(rows):
                    print("chr1", i + 1, "+", "A" * 31, *row, sep="\t", file=f)
            subprocess.run([sys.executable, script, "-i", path, "-o", out], check=True)
            audit = json.loads(out.with_suffix(".tsv.audit.json").read_text())
            assert audit["depth"] == 1 + include
            assert len(out.with_suffix(".q05.tsv").read_text().splitlines()) == 1
            assert audit["fraction"] == int(include)
            assert "p_b" in out.read_text().splitlines()[0]
            assert audit["tested"] == {"a": 1 + include, "b": 0}
            if include:
                row = pl.read_csv(out, separator="\t").row(0, named=True)
                assert row["q_b"] is None
                assert row["q_a"] is None and not row["Fitted_a"]
            if not include:
                assert len(out.read_text().splitlines()) == 1


def test_partition_names():
    from src.filter_sites import combine_partitions, fit_counts

    a = pl.DataFrame(
        {
            "Depth_A.1-p-1": [11],
            "Uncon_A.1-p-1": [2],
            "Depth_Ax1-p-1": [20],
            "Uncon_Ax1-p-1": [5],
            "Depth_A.1-p-2": [12],
            "Uncon_A.1-p-2": [3],
        }
    )
    assert combine_partitions(a).row(0, named=True) == {
        "Depth_A.1-FTO": 23,
        "Uncon_A.1-FTO": 5,
        "Depth_Ax1-FTO": 20,
        "Uncon_Ax1-FTO": 5,
    }
    for bad in [
        a.drop("Depth_A.1-p-2"),
        a.drop("Uncon_A.1-p-2"),
        a.with_columns(
            pl.lit(1).alias("Depth_A.1-FTO"), pl.lit(1).alias("Uncon_A.1-FTO")
        ),
    ]:
        with np.testing.assert_raises(ValueError):
            combine_partitions(bad)
    assert (
        fit_counts(
            np.zeros(101), np.r_[np.ones(100), 10000], np.zeros(101, dtype=int), 21
        )
        is None
    )
