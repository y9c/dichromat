"""Stream direct and transcript-derived alignments in the genome coordinate system."""

import argparse
import subprocess
import tempfile
from contextlib import contextmanager
from itertools import groupby
from pathlib import Path

import pysam
from coralsnake.tbam2gbam import project_group, transcript_lookup
from coralsnake.utils import load_annotation

from resolve import replacements, resolve


@contextmanager
def source_bam(path, paired, samtools):
    if not paired:
        with pysam.AlignmentFile(path, "rb") as src:
            yield src
        return
    with tempfile.TemporaryDirectory() as tmp:
        cmd = [samtools, "collate", "-Ou", path, f"{tmp}/pairs"]
        with subprocess.Popen(cmd, stdout=subprocess.PIPE) as proc:
            with pysam.AlignmentFile(proc.stdout, "rb") as src:
                yield src
            if proc.wait():
                raise subprocess.CalledProcessError(proc.returncode, cmd)


def retained_hits(group):
    """Reconcile each mapped end independently, without promoting an alternative."""
    records = list(group)
    totals = {}
    primary = set()
    for r in records:
        if r.is_unmapped or r.is_supplementary:
            continue
        key = (r.get_tag("RG") if r.has_tag("RG") else None, r.flag & 192)
        totals[key] = totals.get(key, 0) + 1
        if not r.is_secondary:
            if key in primary:
                raise ValueError(f"Multiple primary hits for {r.query_name} {key}")
            primary.add(key)
    for r in records:
        key = (r.get_tag("RG") if r.has_tag("RG") else None, r.flag & 192)
        if not r.is_unmapped:
            if key not in primary:
                continue
            r.set_tag("NH", totals[key])
        yield r


def write_projected(reads, out, samtools):
    """Spool only ambiguous hits. The caller coordinate-sorts the emitted stream."""
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "multi.bam"
        multi = None
        try:
            for r in reads:
                if r.is_unmapped or (
                    not r.is_secondary and (not r.has_tag("NH") or r.get_tag("NH") == 1)
                ):
                    out.write(r)
                    continue
                if multi is None:
                    multi = pysam.AlignmentFile(str(path), "wb0", header=out.header)
                multi.write(r)
        finally:
            if multi is not None:
                multi.close()
        if multi is not None:
            with source_bam(str(path), True, samtools) as src:
                for _, group in groupby(src, key=lambda r: r.query_name):
                    for read in retained_hits(group):
                        out.write(read)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--genome", required=True)
    parser.add_argument("--bams", nargs="*", default=[])
    parser.add_argument("--annotations", nargs="*", default=[])
    parser.add_argument("--paired", action="store_true")
    parser.add_argument("--samtools", default="samtools")
    parser.add_argument("--resolve", action="store_true")
    args = parser.parse_args()
    if len(args.bams) != len(args.annotations):
        parser.error("each transcript BAM requires its own annotation")
    with pysam.AlignmentFile(args.genome, "rb") as genome:
        header = genome.header.to_dict()
        header.setdefault("HD", {})["SO"] = "unsorted"
        with pysam.AlignmentFile("-", "wb0", header=header) as out:

            def projected():
                for path, info in zip(args.bams, args.annotations, strict=True):
                    annotation = transcript_lookup(load_annotation(info))
                    moves = (
                        replacements(path, info[:-4] + ".fa")
                        if args.resolve and args.paired
                        else {}
                    )
                    with source_bam(path, args.paired, args.samtools) as src:
                        for _, group in groupby(src, key=lambda r: r.query_name):
                            records = group
                            if moves:
                                records = resolve(records, moves)
                            yield from project_group(
                                records,
                                annotation,
                                out.header,
                            )
                yield from genome

            write_projected(projected(), out, args.samtools)


if __name__ == "__main__":
    main()
