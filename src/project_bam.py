"""Stream direct and transcript-derived alignments in the genome coordinate system."""

import argparse
import multiprocessing
from collections import deque
from concurrent.futures import ProcessPoolExecutor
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
def source_bam(path, paired, samtools, extra_threads=0):
    if not paired:
        with pysam.AlignmentFile(path, "rb") as src:
            yield src
        return
    with tempfile.TemporaryDirectory() as tmp:
        cmd = [samtools, "collate", "-@", str(extra_threads), "-Ou", path, f"{tmp}/pairs"]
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


def _init_projection(info, header):
    global _annotation, _header
    _annotation = transcript_lookup(load_annotation(info))
    _header = pysam.AlignmentHeader.from_dict(header)


def _project_shard(path):
    target = path.with_suffix(".genome")
    with (
        pysam.AlignmentFile(str(path), "rb") as src,
        pysam.AlignmentFile(str(target), "wb0", header=_header) as dest,
    ):
        for _, group in groupby(src, key=lambda r: r.query_name):
            for r in project_group(group, _annotation, _header):
                dest.write(r)
    path.unlink()
    return target


def _shards(src, tmp, limit):
    # Only split between collated names, including multi-hit pairs.
    groups = groupby(src, key=lambda r: r.query_name)
    for i, (_, first) in enumerate(groups):
        path = Path(tmp) / f"{i}.bam"
        with pysam.AlignmentFile(str(path), "wb0", template=src) as chunk:
            count = 0
            for r in first:
                chunk.write(r)
                count += 1
            for _, group in groups:
                for r in group:
                    chunk.write(r)
                    count += 1
                if count >= limit:
                    break
        yield path


def parallel_project(src, info, header, workers, limit=100000):
    def consume(future):
        path = future.result()
        with pysam.AlignmentFile(str(path), "rb") as f:
            yield from f
        path.unlink()

    with (
        tempfile.TemporaryDirectory() as tmp,
        ProcessPoolExecutor(
            max_workers=workers,
            initializer=_init_projection,
            initargs=(info, header.to_dict()),
            mp_context=multiprocessing.get_context("spawn"),
        ) as pool,
    ):
        queue = deque()
        for path in _shards(src, tmp, limit):
            queue.append(pool.submit(_project_shard, path))
            if len(queue) >= workers + 2:
                yield from consume(queue.popleft())
        while queue:
            yield from consume(queue.popleft())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--genome", required=True)
    parser.add_argument("--bams", nargs="*", default=[])
    parser.add_argument("--annotations", nargs="*", default=[])
    parser.add_argument("--paired", action="store_true")
    parser.add_argument("--grouped", action="store_true", help="Input mates are already adjacent")
    parser.add_argument("--samtools", default="samtools")
    parser.add_argument("--resolve", action="store_true")
    parser.add_argument("--workers", type=int, default=1)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    if len(args.bams) != len(args.annotations):
        parser.error("each transcript BAM requires its own annotation")
    with pysam.AlignmentFile(args.genome, "rb") as genome:
        header = genome.header.to_dict()
        header.setdefault("HD", {})["SO"] = "unsorted"
        with pysam.AlignmentFile("-", "wb0", header=header) as out:

            def projected():
                for path, info in zip(args.bams, args.annotations, strict=True):
                    if args.workers > 1 and args.paired and not args.resolve:
                        # The workers have no input during collate's initial partition pass.
                        with source_bam(path, not args.grouped, args.samtools, min(3, args.workers)) as src:
                            yield from parallel_project(
                                src, info, out.header, args.workers
                            )
                        continue
                    annotation = transcript_lookup(load_annotation(info))
                    moves = (
                        replacements(path, info[:-4] + ".fa")
                        if args.resolve and args.paired
                        else {}
                    )
                    with source_bam(path, args.paired and not args.grouped, args.samtools) as src:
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
