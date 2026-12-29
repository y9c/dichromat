"""Stream direct and transcript-derived alignments in the genome coordinate system."""

import argparse
from contextlib import contextmanager
from itertools import groupby
import subprocess
import tempfile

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
            for path, info in zip(args.bams, args.annotations, strict=True):
                annotation = transcript_lookup(load_annotation(info))
                moves = (
                    replacements(path, info[:-4] + ".fa")
                    if args.resolve and args.paired
                    else {}
                )
                with source_bam(path, args.paired, args.samtools) as src:
                    for _, group in groupby(src, key=lambda r: r.query_name):
                        for read in project_group(
                            resolve(group, moves) if moves else group,
                            annotation,
                            out.header,
                        ):
                            out.write(read)
            for read in genome:
                out.write(read)


if __name__ == "__main__":
    main()
