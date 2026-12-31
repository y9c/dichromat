import csv
import gzip
import subprocess
import sys
from pathlib import Path

import numpy as np
import polars as pl
from scipy.stats import binom

from src import report_html
from src.sum_groups import parse_df

ROOT = Path(__file__).resolve().parents[1]


def test_grouped_counts(tmp_path):
    path = tmp_path / "sample [test].tsv.gz"
    with gzip.open(path, "wt") as f:
        f.write(
            "Chrom\tPos\tStrand\tGeneName\tGenePos\tMotif\tDepth_a\tUncon_a\tDepth_b\tUncon_b\n"
        )
        for i, (d, u, strand) in enumerate(
            [(20, 0, "+"), (19, 2, "+"), (26, 4, "."), (800, 9, "-")]
        ):
            f.write(
                f"01\t{i}\t{strand}\tO'Brien\t1;2\t{'A' * 14}tat\t{d - 2}\t{u}\t2\t\n"
            )
    out = tmp_path / "groups.parquet"
    parse_df(path, ["a", "b"]).sink_parquet(out)
    rows = pl.read_parquet(out)
    assert rows["Chrom"].to_list() == ["01", "01"]
    assert rows["Pos"].to_list() == [0, 3]
    assert rows["M3"].to_list() == ["UAU", "UAU"]
    assert rows["Depth"].to_list() == [20, 800]
    np.testing.assert_array_equal(rows["p"], binom.sf([0, 9], [20, 800], 0.01, loc=1))
    assert parse_df(path, ["b"]).collect().is_empty()


def test_qc_boundaries(tmp_path):
    d = np.array([100] * 51 + [0, 1, 100000, 100001])
    u = np.array(list(range(0, 101, 2)) + [0, 1, 0, 5])
    pl.DataFrame(
        {"Depth_a": d, "Uncon_a": u, "Depth_b": d * 0, "Uncon_b": u * 0}
    ).write_parquet(tmp_path / "q.parquet")
    subprocess.run(
        [
            sys.executable,
            ROOT / "src/mqc_sites.py",
            "heat",
            "sum",
            "ratios",
            "depths",
            "--sites-file",
            "q.parquet",
        ],
        cwd=tmp_path,
        check=True,
    )
    for name, values, bins in [
        ("ratios", u[d > 0] / d[d > 0], np.linspace(0, 1, 51)),
        ("depths", np.minimum(d[d > 0], 100000), np.logspace(0, 5, 51)),
    ]:
        with (tmp_path / name).open() as f:
            rows = list(csv.DictReader(f, delimiter="\t"))
        assert [int(r["a"]) for r in rows] == np.histogram(values, bins)[0].tolist()
        assert all(r["b"] == "0" for r in rows)


def test_adapter_status_and_range(tmp_path):
    from unittest.mock import patch

    path = tmp_path / "fastqc_data.txt"
    path.write_text(
        ">>Adapter Content\twarn\n#Position\tAdapter\n1\t0\n2-5\t3\n>>END_MODULE\n"
    )
    seen = []
    with patch.object(
        report_html, "svg_multi", lambda series, **kwargs: seen.extend(series) or ""
    ):
        report_html.cmd_qc(tmp_path / "qc.html", [tmp_path])
    assert seen == [("adapter", [(1, 0), (3.5, 3)])]
    assert "WARN" in (tmp_path / "qc.html").read_text()
    assert "N/A" in report_html.overview_row("sample", {}, {})
