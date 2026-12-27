"""Stream direct and transcript-derived alignments in the genome coordinate system."""

import argparse
from contextlib import contextmanager
from itertools import groupby
import subprocess
import tempfile

import pysam
from coralsnake.tbam2gbam import remap_to_genome
from coralsnake.utils import load_annotation


def transcripts(path):
    result = {}
    for gene, isoforms in load_annotation(path).items():
        for name, tx in isoforms.items():
            if name in result:
                raise ValueError(f"{path}: ambiguous transcript {name}")
            result[name] = tx
        if len(isoforms) == 1 and gene not in result:
            result[gene] = next(iter(isoforms.values()))
    return result


def project(read, tx, header):
    if read.reference_end is None or read.reference_end > tx.length:
        raise ValueError(f"{read.query_name}: alignment exceeds {read.reference_name}")
    if any(op in (3, 6) for op, _ in read.cigartuples):
        raise ValueError(f"{read.query_name}: unexpected N or P in transcript CIGAR")
    mapped = remap_to_genome(read, header, tx, None)
    if mapped.reference_end > header.get_reference_length(tx.chrom):
        raise ValueError(f"{read.query_name}: projected alignment exceeds {tx.chrom}")
    strand = "-" if read.is_reverse else "+"
    mapped.set_tag(
        "TX", f"{tx.transcript_id},{strand}{read.reference_start},{read.cigarstring}"
    )
    if tx.gene_id:
        mapped.set_tag("GX", tx.gene_id)
    if tx.gene_name:
        mapped.set_tag("GN", tx.gene_name)
    mapped.set_tag("MC", None)
    return mapped


def set_mate(read, mate):
    read.mate_is_unmapped = mate is None
    read.mate_is_reverse = mate is not None and mate.is_reverse
    read.next_reference_id = -1 if mate is None else mate.reference_id
    read.next_reference_start = -1 if mate is None else mate.reference_start
    read.template_length = 0
    if mate is None or read.reference_id != mate.reference_id:
        read.is_proper_pair = False
        return
    left = min(read.reference_start, mate.reference_start)
    right = max(read.reference_end, mate.reference_end)
    first = (read.reference_start, read.is_read2) < (
        mate.reference_start,
        mate.is_read2,
    )
    read.template_length = (right - left) * (1 if first else -1)


def project_group(records, annotation, header):
    pairs = []
    for read in records:
        if read.is_unmapped:
            continue
        tx = annotation.get(read.reference_name)
        if tx is None:
            raise ValueError(f"Missing annotation for {read.reference_name}")
        pairs.append((read, project(read, tx, header)))
    for source, mapped in pairs:
        if source.is_paired:
            # HI identifies a PrismAlign layer, not a mate pair.
            candidates = [
                other
                for r, other in pairs
                if r.is_read1 != source.is_read1
                and r.reference_id == source.next_reference_id
                and r.reference_start == source.next_reference_start
                and r.next_reference_id == source.reference_id
                and r.next_reference_start == source.reference_start
                and r.is_secondary == source.is_secondary
            ]
            set_mate(mapped, candidates[0] if len(candidates) == 1 else None)
        yield mapped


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
    args = parser.parse_args()
    if len(args.bams) != len(args.annotations):
        parser.error("each transcript BAM requires its own annotation")
    with pysam.AlignmentFile(args.genome, "rb") as genome:
        header = genome.header.to_dict()
        header.setdefault("HD", {})["SO"] = "unsorted"
        with pysam.AlignmentFile("-", "wb0", header=header) as out:
            for path, info in zip(args.bams, args.annotations, strict=True):
                annotation = transcripts(info)
                with source_bam(path, args.paired, args.samtools) as src:
                    for _, group in groupby(src, key=lambda r: r.query_name):
                        for read in project_group(group, annotation, out.header):
                            out.write(read)
            for read in genome:
                out.write(read)


if __name__ == "__main__":
    main()
