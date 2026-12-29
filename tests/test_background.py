"""Check ties, GC tails and order-independent background fitting inputs."""

import polars as pl

from src.filter_sites import calculate_background_fitting


def test_background():
    sites = pl.DataFrame({
        "Motif3": ["UCG"] * 8,
        "GC": [0.0, 0.15, 0.20, 0.20, 0.80, 0.85, 1.0, 0.4],
        "Uncon_a": [1, 3, 1, 1, 1, 1, 0, 1],
        "Depth_a": [8, 8, 4, 8, 2, 2, 2, 0],
    })
    for frame in (sites, sites.reverse()):
        bg, _ = calculate_background_fitting(frame, ["a"])
        gc, ratio, count = bg["a"]["UCG"]
        assert gc.to_list() == [0.075, 0.2, 0.8, 0.925]
        assert ratio.to_list() == [0.25, 0.185, 0.5, 0.25]
        assert count.to_list() == [2, 2, 1, 2]


def test_sparse_site_probabilities():
    import numpy as np
    from scipy.stats import chi2
    from src.filter_sites import validate_site_vectorized

    d = np.array([0, 10, 11, 50, 100, 20, 20])
    u = np.array([0, 10, 10, 0, 50, 1, 19])
    b = np.array([0., .1, .1, .3, .5, .5, 0.])
    expected = np.ones(len(d))
    for i in (2, 6):
        a = d[i] * max(.0001, b[i])
        c = d[i] * (1 - max(.0001, b[i]))
        expected[i] = chi2.sf((u[i]-a)**2/a + (d[i]-u[i]-c)**2/c, 1)
    np.testing.assert_allclose(validate_site_vectorized(u, d, b), expected, rtol=1e-13)
    np.testing.assert_array_equal(validate_site_vectorized(u[:2], d[:2], b[:2]), [1., 1.])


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
                print("Chrom\tPos\tStrand\tMotif\tUncon_a\tDepth_a\tUncon_b\tDepth_b", file=f)
                for i, row in enumerate(rows):
                    print("chr1", i + 1, "+", "A" * 31, *row, sep="\t", file=f)
            subprocess.run([sys.executable, script, "-i", path, "-o", out], check=True)
            audit = json.loads(out.with_suffix(".tsv.audit.json").read_text())
            assert audit["depth"] == 1 + include
            assert audit["fraction"] == int(include)
            assert "p_b" in out.read_text().splitlines()[0]
            if not include:
                assert len(out.read_text().splitlines()) == 1
