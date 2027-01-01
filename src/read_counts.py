"""Keep per-run FASTQ accounting identical with and without adapter trimming."""

from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import shutil
import sys
from pathlib import Path


def _copy_mate(paths):
    import pysam

    source, dest = paths
    with pysam.FastxFile(source, persist=False) as reads:
        n = bases = 0
        for read in reads:
            if read.quality is None:
                raise ValueError("Expected FASTQ input")
            n += 1
            bases += len(read.sequence)
    with open(source, "rb") as stream:
        if stream.peek(2)[:2] == b"\x1f\x8b":
            shutil.copyfile(source, dest)
        else:
            with gzip.open(dest, "wb", compresslevel=1) as out:
                shutil.copyfileobj(stream, out, length=1024 * 1024)
    return n, bases


def passthrough(report, *paths, threads=1):
    pairs = list(zip(paths[::2], paths[1::2], strict=True))
    if threads > 1 and len(pairs) == 2:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(_copy_mate, pairs))
    else:
        results = list(map(_copy_mate, pairs))
    counts = {}
    records = None
    for i, (n, bases) in enumerate(results, 1):
        if records is not None and n != records:
            raise ValueError("FASTQ mate counts differ")
        records = n
        counts[f"input_read{i}"] = counts[f"output_read{i}"] = bases
    Path(report).write_text(
        json.dumps(
            {
                "tag": "passthrough",
                "read_counts": {"input": records, "output": records},
                "basepair_counts": counts,
            }
        )
    )


def totals(files):
    counts = [json.loads(Path(f).read_text())["read_counts"] for f in files]
    return tuple(sum(r[k] for r in counts) for k in ("input", "output"))


if __name__ == "__main__":
    if sys.argv[1] == "copy-mates":
        passthrough(*sys.argv[3:], threads=int(sys.argv[2]))
    elif sys.argv[1] == "copy":
        passthrough(*sys.argv[2:])
    else:
        raw, clean = totals(sys.argv[1:])
        print(f"Raw\t{raw}\nClean\t{clean}")
