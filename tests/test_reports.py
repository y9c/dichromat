"""Exercise real CoralSnake exports and the two-sample HTML report."""

import gzip
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile

from src.report_sites import site_context

ROOT = Path(__file__).resolve().parents[1]


def test_reports():
    src = ROOT / "src"
    env = dict(os.environ)
    for script in ("report_html", "motif_enrich"):
        env[script.upper()] = shlex.join([sys.executable, str(src / (script + ".py"))])
    with tempfile.TemporaryDirectory(prefix="site test '") as folder:
        root = Path(folder)
        (root / "sites.tsv").write_text("Depth_a\tUncon_a\tStrand\n10\t5\t+\n2\t0\t-\n0\t0\t+\n")
        subprocess.run(
            [sys.executable, src / "mqc_sites.py", "heat", "summary", "ratio", "depth",
             "--sites-file", "sites.tsv"], cwd=root, check=True,
        )
        assert (root / "summary").read_text().splitlines()[-1].split("\t") == [
            "a", "2", "6.0", "0.25", "0.5", "1", "1", "1"
        ]
        for name in ("ratio", "depth"):
            bins = (root / name).read_text().splitlines()[1:]
            assert sum(int(row.split("\t")[1]) for row in bins) == 2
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
        single = root / "single.tsv.gz"
        with gzip.open(single, "wt") as fh:
            fh.write("Motif\tDepth_A\n")
            for value in ("", ".", "NA", "null", "0", "2", "3.5"):
                fh.write(f"acgt\t{value}\n")
        assert site_context(single) == (True, {"ACGT": 5.5})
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
        assert "Unconverted fraction by motif · mean across sites" in html
        assert "Conversion rate by motif" not in html
        with gzip.open(sites, "wt") as fh:
            fh.write(header)
        (root / "filtered.tsv").write_text("Motif\tp_A\tp_B\n")
        subprocess.run(cmd, check=True, cwd=root, env=env)
        assert 'id="logo"' not in (root / "sites.html").read_text()
        subprocess.run(cmd[: cmd.index("--by-motif")], check=True, cwd=root, env=env)
        assert 'id="logo"' not in (root / "sites.html").read_text()


def test_assay_target():
    import yaml

    repo = ROOT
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
            paired = "R2" in config["samples"]["sample1"]["data"][0]
            if paired:
                raw = data.parent.parent / "all_bases" / data.name
                raw.parent.mkdir()
                with gzip.open(raw, "wt") as out:
                    out.write("chrom\tpos\tstrand\tmotif\tu0\tu1\tm0\tm1\n")
                    out.write(f"chr1\t1\t+\t{'G' * 15}C{'G' * 15}\t2\t3\t0\t1\n")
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
            fields = row.split("\t")
            assert fields[0] == ("GCG" if ct else "GAG")
            assert int(fields[3]) == 4
            assert int(fields[7]) == (6 if paired else 4)


def test_dependencies():
    for reverse in (False, True):
        _check_counts(reverse)


def _check_counts(reverse):
    import pysam
    import yaml

    repo = ROOT
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        ref = root / "internal_files/ref/genome.fa"
        ref.parent.mkdir(parents=True)
        ref.write_text(">chr1\n" + "ACGT" * 40 + "\n")
        pysam.faidx(str(ref))
        bam = root / "genome/sample1.bam"
        bam.parent.mkdir()
        with pysam.AlignmentFile(
            bam, "wb", reference_names=["chr1"], reference_lengths=[160]
        ) as out:
            for i, (flag, ns, yf) in enumerate(
                [(0, 0, 2), (0, 0, 0), (0, 3, 2), (16, 0, 2)]
            ):
                read = pysam.AlignedSegment(out.header)
                read.query_name = f"read{i}"
                read.reference_id, read.reference_start = 0, 40
                read.mapping_quality, read.flag = 60, flag ^ (16 if reverse else 0)
                read.cigarstring = "40M"
                read.query_sequence = (
                    ("GTGT" if not flag else "ACAC") * 10 if yf else "ACGT" * 10
                )
                read.query_qualities = [35] * 40
                read.tags = [("NS", ns), ("Yf", yf), ("Zf", 0)]
                out.write(read)
        pysam.index(str(bam))
        cfg = yaml.safe_load((repo / "config_ecoli.yaml").read_text())
        cfg.pop("container")
        cfg["mapping"]["library"] = "R" if reverse else "F"
        for n in (1, 2):
            with gzip.open(root / f"r{n}.fq.gz", "wt") as out:
                seq = ("ACGTACGT" if n == 1 else "AAGTGCCT") + "ACGT" * 23
                out.write("@read\n" + seq + "\n+\n" + "I" * 100 + "\n")
        cfg["samples"] = {
            mode: {"adapter": "TAKARAV3", "data": [{"R1": "r1.fq.gz", **extra}]}
            for mode, extra in [("sample1", {}), ("paired", {"R2": "r2.fq.gz"})]
        }
        target = "internal_files/pileup/per_sample/sample1.genome.tsv.gz"
        trims = [
            ".tmp/trim/SE/sample1_run1_R1.fq.gz",
            ".tmp/trim/PE/paired_run1_R1.fq.gz",
            ".tmp/trim/PE/paired_run1_R2.fq.gz",
        ]
        for ct in (False, True):
            cfg["pileup_ct"] = ct
            (root / "config.yaml").write_text(yaml.safe_dump(cfg))
            subprocess.run(
                [
                    "snakemake",
                    target,
                    *trims,
                    "-s",
                    repo / "Snakefile",
                    "--cores",
                    "1",
                    "--configfiles",
                    "config.yaml",
                    "--allowed-rules",
                    "run_countmut",
                    "trim_reads",
                ],
                cwd=root,
                check=True,
            )
            with gzip.open(root / target, "rt") as f:
                rows = [line.rstrip().split("\t") for line in f]
            assert rows[0] == "chrom pos strand motif u0 u1 m0 m1".split()
            assert len(rows) == 21
            plus, minus = (42, 43) if ct else (41, 44)
            assert [(int(r[1]), r[2]) for r in rows[1:]] == [
                (pos + 4 * i, strand)
                for i in range(10)
                for pos, strand in [(plus, "+"), (minus, "-")]
            ]
            for _, pos, strand, motif, *counts in rows[1:]:
                assert motif[15] == ("C" if ct else "A")
                assert counts[:2] == (["1", "0"] if strand == "+" else ["0", "0"])
                assert counts[2:] == (
                    ["0", "1"] if 43 <= int(pos) <= 78 else ["1", "0"]
                )
            records = []
            for file in trims:
                with gzip.open(root / file, "rt") as stream:
                    name, seq, sep, qual = stream.read().splitlines()
                assert (
                    name.startswith("@read")
                    and sep == "+"
                    and len(seq) == len(qual) > 0
                )
                records.append(name)
            assert records[1] == records[2] == "@read_AAGTGCCT", records
            (root / target).unlink()


def test_spike_counts():
    import pysam

    script = ROOT / "src" / "bam_conv.py"
    with tempfile.TemporaryDirectory() as folder:
        bam = str(Path(folder) / "sample.genes.bam")
        header = {"SQ": [{"SN": f"probe_{n}", "LN": 20} for n in (0, 50, 100)]}
        with pysam.AlignmentFile(bam, "wb", header=header) as out:
            for i, base in enumerate("ACT"):
                for j, tags in enumerate(("Yf", "Zf", "Yf Zf")):
                    read = pysam.AlignedSegment()
                    read.query_name = f"r{i}_{j}"
                    read.reference_id = i
                    read.reference_start = 0
                    read.query_sequence = base * 17 + ("A" if j == 2 else "G")
                    read.cigarstring = "18M"
                    read.set_tag("MD", "18" if j == 2 else "17A0")
                    for tag in tags.split():
                        read.set_tag(tag, 5)
                    out.write(read)
        pysam.index(bam)
        result = subprocess.check_output([sys.executable, str(script), "-t", "1", bam], text=True)
        assert result.splitlines()[1:] == [
            "sample\t0\t100.000%\t0.000%\tNA",
            "sample\t50\t100.000%\tNA\t0.000%",
            "sample\t100\t100.000%\tNA\tNA",
        ], result


if __name__ == "__main__":
    test_spike_counts()
    test_reports()
    test_assay_target()
    test_dependencies()


def test_motif_layers():
    with tempfile.TemporaryDirectory(prefix="transcript run '") as folder:
        root = Path(folder)
        sites = root / "sites.tsv"
        sites.write_text("Depth_Depth_a.1\tUncon_Depth_a.1\n20\t2\n")
        motifs = []
        for sample, layer, count in [
            ("transcript.1", "genome", 2), ("b", "genome", 4), ("b", "genes", 8)
        ]:
            path = root / f"{sample}.{layer}.tsv"
            path.write_text(f"Motif\tUnconverted\tDepth\nGAC\t{count}\t10\n")
            motifs.append(path)
        subprocess.run(
            [sys.executable, ROOT / "src/mqc_sites.py", "heat", "summary", "ratio", "depth",
             "--reftype-table", "genes=g", "genome=h", "--sites-file", sites,
             "--motif-files", *motifs], cwd=root, check=True,
        )
        assert (root / "summary").read_text().splitlines()[1].startswith("Depth_a.1\t")
        assert (root / "g").read_text().splitlines() == ["GAC", "0.8"]
        assert (root / "h").read_text().splitlines() == ["GAC", "0.3"]
