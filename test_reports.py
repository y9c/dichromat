"""Exercise real CoralSnake exports and the two-sample HTML report."""

import gzip
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile

from src.report_sites import site_context


def test_reports():
    src = Path(__file__).resolve().parent / "src"
    env = dict(os.environ)
    for script in ("report_html", "motif_enrich"):
        env[script.upper()] = shlex.join([sys.executable, str(src / (script + ".py"))])
    with tempfile.TemporaryDirectory(prefix="site test '") as folder:
        root = Path(folder)
        attrs = 'gene_id "g"; transcript_id "t";'
        (root / "ref.gtf").write_text(
            "".join(
                f"chr1\tt\t{feature}\t{start}\t{end}\t.\t+\t.\t{attrs}\n"
                for feature, start, end in [
                    ("gene", 1, 400),
                    ("transcript", 1, 400),
                    ("exon", 1, 400),
                    ("start_codon", 40, 42),
                    ("stop_codon", 320, 322),
                ]
            )
        )
        motif = "A" * 31
        sites = root / "data set.tsv.gz"
        header = "Chrom\tPos\tStrand\tGene\tGenePos\tMotif\tDepth_A\tDepth_B\n"
        with gzip.open(sites, "wt") as fh:
            fh.write(header)
            for pos in (100, 110):
                fh.write(f"chr1\t{pos}\t+\tg\t{pos}\t{motif}\t2\t3\n")
        assert site_context(sites) == (True, {motif: 10})
        (root / "filtered.tsv").write_text(f"Motif\tp_A\tp_B\n{motif}\t0.1\t0.2\n")
        (root / "qc.tsv").write_text("Sample\tCount\nA\t1\nB\t1\n")
        files = ["A.genome.tsv", "B.genome.tsv"]
        for file in files:
            (root / file).write_text(
                "Motif\tCount\tUnconverted\tDepth\tRatio\tCount_all\tUnconverted_all\tDepth_all\tRatio_all\n"
                "AAA\t10\t3\t10\t0.3\t20\t15\t30\t0.5\n"
            )
        cmd = [
            sys.executable,
            src / "report_sites.py",
            "sites.html",
            "--mqc",
            "qc.tsv",
            "--sites",
            sites,
            "--gtf",
            "ref.gtf",
            "--filtered",
            "filtered.tsv",
            "--samples",
            "A",
            "B",
            "--by-motif",
            *files,
            "--by-motif-genome",
            *files,
        ]
        subprocess.run(cmd, check=True, cwd=root, env=env)
        html = (root / "sites.html").read_text()
        for name in ["logo", "metagene", "motifconv", "motiffig_41", "motiffig_42"]:
            assert html.count(f'id="{name}"') == 1, name
        assert html.count("<main>") == 1
        with gzip.open(sites, "wt") as fh:
            fh.write(header)
        subprocess.run(cmd[: cmd.index("--by-motif")], check=True, cwd=root, env=env)
        assert 'id="logo"' not in (root / "sites.html").read_text()


def test_assay_target():
    import yaml

    repo = Path(__file__).resolve().parent
    for template, ct, scheme in [
        ("config.yaml", True, "CAM"),
        ("config_ecoli.yaml", False, "MK"),
    ]:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config = yaml.safe_load((repo / template).read_text())
            config.pop("container")
            config["pileup_ct"] = ct
            for layer in config["mapping"]["layers"]:
                if layer["scheme"] == "MK":
                    layer["scheme"] = scheme
            (root / "config.yaml").write_text(yaml.safe_dump(config))
            data = root / "internal_files/pileup/per_sample/sample1.genome.tsv.gz"
            data.parent.mkdir(parents=True)
            with gzip.open(data, "wt") as out:
                out.write("chrom\tpos\tstrand\tmotif\tu0\tu1\tm0\tm1\n")
                for i, base in enumerate("AC", 1):
                    out.write(f"chr1\t{i}\t+\t{'G' * 15}{base}{'G' * 15}\t0\t3\t0\t1\n")
            target = "internal_files/stats/ratio/by_motif/sample1.genome.tsv"
            subprocess.run(
                [
                    "snakemake",
                    target,
                    "-s",
                    repo / "Snakefile",
                    "--cores",
                    "1",
                    "--configfiles",
                    "config.yaml",
                    "--allowed-rules",
                    "motif_rate",
                ],
                cwd=root,
                check=True,
            )
            header, row = (root / target).read_text().splitlines()
            assert row.split("\t")[0] == ("GCG" if ct else "GAG")


if __name__ == "__main__":
    test_reports()
    test_assay_target()
