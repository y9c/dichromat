"""Compare SIF launch, imports and mapping on one host."""

import hashlib
import random
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

images = ["stable", "compact", "zstd"]
with tempfile.TemporaryDirectory(dir=Path.cwd()) as work:
    prefix = [
        "apptainer",
        "exec",
        "--cleanenv",
        "--bind",
        f"{work}:/bench",
        "--pwd",
        "/bench",
    ]
    rng = random.Random(42)
    ref = "".join(rng.choices("ACGT", k=1000000))
    Path("ref.fa").write_text(">chr1\n" + ref + "\n")
    with open("r1.fq", "w") as a, open("r2.fq", "w") as b:
        for i in range(30000):
            pos = rng.randrange(len(ref) - 250)
            r2 = ref[pos + 175 : pos + 250].translate(str.maketrans("ACGT", "TGCA"))[
                ::-1
            ]
            for f, seq in [(a, ref[pos : pos + 75]), (b, r2)]:
                f.write(f"@r{i}\n{seq}\n+\n{'I' * 75}\n")

    def run(image, cmd, capture=False):
        return subprocess.run(
            [*prefix, image + ".sif", *cmd],
            check=True,
            stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
        ).stdout

    for name in images:
        print("SIZE", name, Path(name + ".sif").stat().st_size, flush=True)
        run(
            name,
            [
                "prismalign",
                "build",
                "-p",
                "MK",
                "-t",
                "2",
                "-r",
                "ref.fa",
                "-i",
                "idx-" + name,
            ],
        )

    for key, cmd in [
        ("launch", ["true"]),
        (
            "import",
            [
                "python",
                "-c",
                "import prismalign, coralsnake.tbam2gbam, pysam, polars, scipy.stats, duckdb",
            ],
        ),
        ("SE", ["-1", "r1.fq"]),
        ("PE", ["-1", "r1.fq", "-2", "r2.fq"]),
    ]:
        samples = {n: [] for n in images}
        hashes = set()
        for i in range(6):
            for name in images[i % 3 :] + images[: i % 3]:
                mapping = key in ("SE", "PE")
                args = (
                    [
                        "prismalign",
                        "map",
                        "-p",
                        "MK",
                        "-i",
                        "idx-" + name,
                        "-t",
                        "2",
                        "-o",
                        "out.bam",
                        *cmd,
                    ]
                    if mapping
                    else cmd
                )
                start = time.monotonic()
                run(name, args)
                samples[name].append(time.monotonic() - start)
                if mapping:
                    records = run(
                        name, ["samtools", "view", "out.bam"], True
                    ).splitlines()
                    assert len(records) >= 30000
                    hashes.add(hashlib.sha256(b"\n".join(sorted(records))).hexdigest())
        for n, v in samples.items():
            print(
                "RESULT",
                key,
                n,
                round(statistics.median(v), 4),
                [round(x, 4) for x in v],
                flush=True,
            )
        if mapping:
            print("SAM", key, hashes, flush=True)
            assert len(hashes) == 1
