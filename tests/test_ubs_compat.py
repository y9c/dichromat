from pathlib import Path

import polars as pl
import pytest
from scipy.stats import binomtest

from src.ubs_compat import replay


def archive(path, sample, entries):
    frame = pl.DataFrame(
        entries, schema=["pos", "strand", "u", "d", "multi", "lost"], orient="row"
    )
    cols = {"ref": pl.lit("22")}
    for view in ["filtered", "unfiltered"]:
        for kind in ["uniq", "multi"]:
            for state in ["converted", "unconverted"]:
                v = pl.col("multi") if kind == "multi" else pl.col("d") - pl.col("u")
                if state == "unconverted":
                    v = pl.col("u") if kind == "uniq" else pl.lit(0)
                elif view == "unfiltered" and kind == "uniq":
                    v += pl.col("lost")
                cols[f"{state}BaseCount_{view}_{kind}"] = v
    frame.select("pos", "strand", **cols).write_ipc(path / f"{sample}.genome.arrow")


def test_group_and_control(tmp_path: Path):
    data = [
        (1, "+", 1, 100, 0, 0),
        (2, "+", 2, 10, 0, 0),
        (2, "-", 4, 20, 5, 0),
        (3, "+", 3, 20, 0, 20),
    ]
    archive(tmp_path, "a", data)
    archive(tmp_path, "b", [(1, "+", 0, 100, 0, 0), (2, "+", 1, 10, 0, 0)])
    archive(tmp_path, "ctrl", [(1, "+", 10, 20, 0, 0)])
    samples = {"a": {"group": "g"}, "b": {"group": "g"}, "ctrl": {"treated": False}}
    dest = tmp_path / "out"
    replay(samples, tmp_path, dest, ["genome"])
    assert (dest / "prefilter/genome.tsv").read_text() == "22\t2\t+\n"
    bg = (0.01 + 0.2 + 0.15) / 3
    assert float((dest / "background/a.genome.tsv").read_text()) == pytest.approx(bg)

    def row(name):
        return pl.read_csv(dest / f"filtered/{name}.genome.tsv", separator="\t").row(
            0, named=True
        )

    assert row("a")["pval"] == pytest.approx(
        binomtest(2, 10, bg, alternative="greater").pvalue
    )
    assert row("ctrl")["pval"] == 1 and not row("ctrl")["passed"]
    with pytest.raises(FileExistsError):
        replay(samples, tmp_path, dest, ["genome"])


def test_empty_mask_and_no_background(tmp_path):
    dest = tmp_path / "out"
    archive(tmp_path, "a", [(1, "+", 0, 30, 0, 0)])
    replay({"a": {}}, tmp_path, dest, ["genome"])
    assert pl.read_csv(dest / "filtered/a.genome.tsv", separator="\t").is_empty()
    archive(tmp_path, "a", [(1, "+", 3, 30, 0, 0)])
    with pytest.raises(ValueError, match="outside"):
        replay({"a": {}}, tmp_path, tmp_path / "missing", ["genome"])
    assert not (tmp_path / "missing").exists()
