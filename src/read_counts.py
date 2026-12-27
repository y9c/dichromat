"""Keep per-run FASTQ accounting identical with and without adapter trimming."""

import gzip
import json
import shutil
import sys
from pathlib import Path


def passthrough(report, *paths):
    import pysam

    counts = {}
    records = None
    for i, (source, dest) in enumerate(zip(paths[::2], paths[1::2], strict=True), 1):
        with pysam.FastxFile(source, persist=False) as reads:
            n = bases = 0
            for read in reads:
                if read.quality is None:
                    raise ValueError("Expected FASTQ input")
                n += 1
                bases += len(read.sequence)
        if records is not None and n != records:
            raise ValueError("FASTQ mate counts differ")
        records = n
        counts[f"input_read{i}"] = counts[f"output_read{i}"] = bases
        with open(source, "rb") as stream:
            if stream.peek(2)[:2] == b"\x1f\x8b":
                shutil.copyfile(source, dest)
            else:
                with gzip.open(dest, "wb", compresslevel=1) as out:
                    shutil.copyfileobj(stream, out)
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
    if sys.argv[1] == "copy":
        passthrough(*sys.argv[2:])
    else:
        raw, clean = totals(sys.argv[1:])
        print(f"Raw\t{raw}\nClean\t{clean}")
