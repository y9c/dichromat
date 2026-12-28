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
