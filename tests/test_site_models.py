import json
import subprocess
import sys
from pathlib import Path

import numpy as np
import polars as pl
from scipy.stats import fisher_exact

from src.filter_sites import matched_tail, profiles


def test_controls():
    names = ["sample", "control", "second"]
    target, ctrl = profiles({"sample": {"assay": "etam", "ivt": "control"}}, names)
    assert list(target) == ["sample", "second"] and ctrl == {"control"}
    for spec in [
        {"bad": "cam"},
        {"sample": "typo"},
        {"sample": {"assay": "etam", "ivt": "sample"}},
        {"sample": {"assay": "glori", "ivt": "control"}},
        {"sample": {"assay": "etam", "ivt": "control"}, "control": "generic"},
    ]:
        with np.testing.assert_raises(ValueError):
            profiles(spec, names)
    p = matched_tail(
        np.array([10, 10, 10]),
        np.array([20] * 3),
        np.array([1, 0, 15]),
        np.array([20, 10, 20]),
    )
    np.testing.assert_allclose(
        p[0], fisher_exact([[10, 10], [1, 19]], alternative="greater").pvalue
    )
    assert list(p[1:]) == [1, 1]


def test_end_to_end(tmp_path):
    path = tmp_path / "sites.tsv"
    out = tmp_path / "filtered.tsv"
    n = 500
    with path.open("w") as f:
        print(
            "Chrom",
            "Pos",
            "Strand",
            "Motif",
            "Depth_s",
            "Uncon_s",
            "Depth_i",
            "Uncon_i",
            sep="\t",
            file=f,
        )
        for j in range(n):
            print(
                "22",
                j * 10000 + 1,
                "+",
                "A" * 31,
                100,
                80 if j < 3 else 1,
                5 if j == 2 else 100,
                80 if j in (1, 3) else 0,
                sep="\t",
                file=f,
            )
    for assay in ["cam", "glori", "etam", {"assay": "etam", "ivt": "i"}]:
        subprocess.run(
            [
                sys.executable,
                Path(__file__).resolve().parents[1] / "src/filter_sites.py",
                "-i",
                path,
                "-o",
                out,
                "--priority",
                "--adaptive",
                *(["--adaptive-q", "0.015"] if assay == "cam" else []),
                "--site-models",
                json.dumps({"s": assay}),
            ],
            check=True,
        )
        audit = json.loads((tmp_path / "filtered.tsv.audit.json").read_text())
        hits = pl.read_csv(tmp_path / "filtered.q05.tsv", separator="\t")
        assert audit["tested"]["s"] == n and 1 in hits["Pos"]
        short = pl.read_csv(tmp_path / "filtered.priority.tsv", separator="\t")
        assert len(short) == audit["priority"]
        adaptive = pl.read_csv(tmp_path / "filtered.adaptive.tsv", separator="\t")
        cutoff = 0.015 if assay == "cam" else 0.01
        assert audit["adaptive_q"] == cutoff
        assert len(adaptive) == audit["adaptive"]
        assert 1 in adaptive["Pos"]
        assert ("WeightedQ_i" in adaptive) == (not isinstance(assay, dict))
        assert adaptive.select(pl.any_horizontal([
            pl.col(c) <= cutoff for c in adaptive.columns if c.startswith("WeightedQ_")
        ]).all()).item()
        assert set(short["Pos"]) <= set(hits["Pos"])
        if isinstance(assay, dict):
            assert "Priority_i" not in short
            assert audit["tested"] == {"s": n}
            assert "q_i" not in hits and "Depth_i" not in hits
            assert hits["Pos"].to_list() == [1]
        else:
            assert audit["tested"]["i"] == n - 1


def test_paired_offset_and_minimum_support():
    from src.filter_sites import paired_null

    # Systematic differences in retention affect every position except one spike.
    sites = pl.DataFrame(
        {
            "Motif3": ["CAG"] * 300,
            "GC": [0.6] * 300,
            "Uncon_t": [200] * 299 + [800],
            "Depth_t": [1000] * 300,
            "Uncon_c": [100] * 300,
            "Depth_c": [1000] * 300,
        }
    )
    p = paired_null(sites, "t", "c")
    assert min(p[:-1]) > 0.45 and p[-1] < 1e-8
    assert np.all(paired_null(sites.tail(99), "t", "c") == 1)
    np.testing.assert_allclose(p, paired_null(sites.reverse(), "t", "c")[::-1])



def test_priority_requires_same_library():
    from src.filter_sites import priority_sites

    hits = pl.DataFrame({
        "Depth_x": [50, 51, 15, 15, 14, 15],
        "Uncon_x": [5, 5, 4, 5, 5, 5],
        "q_x": [0.004, 0.001, 0.001, 0.005, 0.001, None],
        "Depth_y": [15] * 6, "Uncon_y": [5] * 6,
        "q_y": [None, 0.02, 0.03, 0.03, 0.02, 0.001],
    })
    out = priority_sites(hits, ["x", "y"])
    assert out["Priority_x"].to_list() == [True, False]
    assert out["Priority_y"].to_list() == [False, True]
    assert priority_sites(hits.head(0), ["x", "y"]).schema == out.schema


def test_adaptive_weights_exclude_own_fold_and_preserve_family():
    from src.filter_sites import adaptive_family, adaptive_scores

    sites = pl.DataFrame({
        "Pos": [10, 20, 30, 100010, 100020, 100030, 200000],
        "Motif3": ["AAC", "AAC", "AAA", "AAC", "AAC", "AAA", "GAG"],
        "Depth_s": [20] * 6 + [10],
    })
    family = adaptive_family(sites, "s")
    p = np.array([0.01, 1., 0.01, 1e-9, 1e-10, 1., 1.])
    q, w = adaptive_scores(sites, p, family)
    assert w[0] > w[2] and q[0] < q[2]
    assert np.allclose(w[:6].reshape(2, 3).sum(axis=1), 3)
    assert np.all(q[p == 1] == 1)
    p[2] = 1e-12
    _, other = adaptive_scores(sites, p, family)
    assert np.allclose(other[:3], w[:3])
    assert other[5] > w[5]


def test_adaptive_empty_family():
    from src.filter_sites import adaptive_scores

    q, w = adaptive_scores(pl.DataFrame(), np.ones(2), pl.DataFrame({"Motif3": []}))
    assert np.all(q == 1) and np.all(w == 1)
