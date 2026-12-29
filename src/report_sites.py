#!/usr/bin/env python3
"""report_sites.py: render all site-related report sections into one sites.html.

Sections rendered (via report_html.py modes):
  * site table        (tables)   from mqc_sites stats
  * metagene          (metagene) from sites.tsv.gz + GTF
  * sequence logo     (logo)     from sites.tsv.gz
  * motif conversion  (motifconv) per sample x reftype
  * motif enrichment  (motiffig)  per sample

Usage:
  report_sites.py OUT.html \
    --mqc f1.tsv f2.tsv ... \
    --motif-ratio r1.tsv r2.tsv ... \
    --sites sites.tsv.gz --gtf gtf \
    --by-motif m1.tsv m2.tsv ... \
    --by-motif-genome g1.tsv g2.tsv ... \
    --filtered filtered.tsv \
    --samples s1 s2 ...
"""

import argparse
import re
import os
import subprocess
import sys
import shlex
import gzip
from collections import Counter
from pathlib import Path
import tempfile

REPORT_HTML = os.environ.get("REPORT_HTML", "report_html")
CORALSNAKE = os.environ.get("CORALSNAKE", "coralsnake")
MOTIF_ENRICH = os.environ.get("MOTIF_ENRICH", "motif_enrich")


def run(tool, *args):
    cmd = shlex.split(tool)
    if (tool == REPORT_HTML and len(cmd) == 2
            and Path(cmd[0]).resolve() == Path(sys.executable).resolve()
            and Path(cmd[1]).resolve() == Path(__file__).with_name("report_html.py").resolve()):
        if __package__:
            from . import report_html
        else:
            import report_html
        if report_html.main(list(map(str, args))):
            raise RuntimeError(f"Failed to render {args[0]}")
        return
    subprocess.run([*cmd, *args], check=True)


def site_context(sites):
    """Sum depth once per motif before handing weights to CoralSnake."""
    valid = re.compile("[ACGTUN]+").fullmatch
    weights = Counter()
    present = False
    with gzip.open(sites, "rt") as fh:
        header = next(fh, "").rstrip("\r\n").split("\t")
        depth = [i for i, h in enumerate(header) if h.startswith("Depth_")]
        motif_col = header.index("Motif") if "Motif" in header else 5
        single = depth[0] if len(depth) == 1 else None
        missing = {"", ".", "NA", "null"}
        for line in fh:
            if line.isspace():
                continue
            present = True
            row = line.rstrip("\r\n").split("\t")
            motif = row[motif_col].upper()
            if not valid(motif):
                continue
            if single is not None:
                value = row[single]
                if value in missing:
                    continue
                total = float(value)
            else:
                total = sum(float(row[i]) for i in depth if row[i] not in missing)
            if total > 0:
                weights[motif] += total
    return present, weights


def has_rows(path):
    with open(path) as fh:
        next(fh, None)
        return any(line.strip() for line in fh)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("output")
    ap.add_argument("--mqc", nargs="+", required=True)
    ap.add_argument("--motif-ratio", nargs="+", default=[])
    ap.add_argument("--sites", required=True)
    ap.add_argument("--gtf", required=True)
    ap.add_argument("--by-motif", nargs="+", default=[])
    ap.add_argument("--by-motif-genome", nargs="+", default=[])
    ap.add_argument("--filtered", required=True)
    ap.add_argument("--samples", nargs="+", required=True)
    ap.add_argument("--reftypes", nargs="+", default=[])
    ap.add_argument("--base", default="A")
    args = ap.parse_args()
    if args.by_motif_genome and len(args.by_motif_genome) != len(args.samples):
        ap.error("provide one genome motif file per sample")

    tmpdir = tempfile.mkdtemp(prefix="report_sites_")
    try:
        sections = []

        has_sites, weights = site_context(args.sites)
        root = Path(tmpdir)
        table = root / "tables.html"
        run(REPORT_HTML, "tables", table, *args.mqc, *args.motif_ratio)
        sections.append(table)

        if weights:
            motifs = root / "weights.tsv"
            with motifs.open("w") as fh:
                for motif, weight in weights.items():
                    print(motif, weight, sep="\t", file=fh)
        else:
            motifs = None
        del weights

        if has_sites:
            profile = root / "profile.tsv"
            run(
                CORALSNAKE,
                "metagene",
                "-i",
                args.sites,
                "-g",
                args.gtf,
                "-H",
                "--meta-columns",
                "1,2,3",
                "--bins",
                "100",
                "--export-profile",
                profile,
            )
            meta = root / "metagene.html"
            run(REPORT_HTML, "metagene", meta, profile)
            sections.append(meta)

        if motifs is not None:
            matrix = root / "logo.tsv"
            run(CORALSNAKE, "logo", "-i", motifs, "--matrix", matrix)
            logo = root / "logo.html"
            run(REPORT_HTML, "logo", logo, matrix)
            sections.append(logo)

        if any(map(has_rows, args.by_motif)):
            conversion = root / "conversion.html"
            run(REPORT_HTML, "motifconv", conversion, *args.by_motif)
            sections.append(conversion)

        with open(args.filtered) as fh:
            columns = next(fh, "").rstrip("\r\n").split("\t")
        for i, genome in enumerate(args.by_motif_genome):
            sample = args.samples[i]
            if f"p_{sample}" not in columns or not has_rows(genome):
                continue
            enriched = root / f"enrichment_{i}.tsv"
            run(
                MOTIF_ENRICH,
                "-i",
                genome,
                "-f",
                args.filtered,
                "-s",
                sample,
                "-b",
                args.base,
                "-o",
                enriched,
            )
            panel = root / f"enrichment_{i}.html"
            run(REPORT_HTML, "motiffig", panel, enriched, sample)
            sections.append(panel)

        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        run(REPORT_HTML, "assemble", args.output, *sections)
    finally:
        import shutil

        shutil.rmtree(tmpdir, ignore_errors=True)
    print(f"[report_sites] wrote {args.output}")


if __name__ == "__main__":
    sys.exit(main())
