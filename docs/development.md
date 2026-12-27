# Developing LITMUS

Start with the [Snakefile](../Snakefile) for the default targets and execution stages.
The [human](../config.yaml) and [E. coli](../config_ecoli.yaml) examples override
[packaged defaults](../default.yaml). Keep sample data outside the checkout.

| Directory | What belongs here |
| --- | --- |
| [workflow](../workflow) | Shared configuration in `common.smk` and Snakemake rules grouped by stage |
| [src](../src) | Python tools for projection, site tables and reports |
| [docker](../docker) | Container entrypoint, installed as `/pipeline/entrypoint` |
| [tests](../tests) | Synthetic integration checks for mapping, projection, counts and reports |
| [docs/figures](figures) | README illustrations |

## Test and build

Use the versions pinned in the [Dockerfile](../Dockerfile) and put samtools
on PATH. Run from the repository root.

```bash
make test
make docker-build
make sif
make package
```

`make test` runs `python -m tests` in temporary sample directories. Docker
runs the same suite through a BuildKit mount so test files stay out of the image.
The nightly build repeats the suite inside the compressed SIF.

`make sif` requires Apptainer and the local Docker image. It writes
`dist/litmus.sif` using Zstandard with 256 KiB blocks. For older clusters use
`make sif SIF_COMPRESSION="-comp gzip"`. See the
[compression comparison](https://github.com/y9c/litmus/actions/runs/52111050106).

`make package` archives committed files and writes a SHA-256 checksum in
`dist/`. Keep the Snakefile and its workflow directory together.
See [build and publication](../.github/workflows/README.md) for release triggers.

## Private regression data

Extract the verified fixture archive into a fresh directory. On an allocated
Linux node run `bash tests/real.sh /path/to/litmus.sif /path/to/fixtures`.
The runner verifies the manifest and restored FASTQs, then checks BAM integrity,
site tables and reports. These are smoke tests, not estimates of accuracy.

SPRING is only needed on the host during restoration. If it is absent on
Linux x86-64, the runner downloads a checksum-pinned Bioconda package to
temporary storage. For offline runs set `SPRING_ARCHIVE` to the absolute path
of `spring-1.1.1-h4ac6f70_3.tar.bz2`. Keep reads and results outside Git.

For paired A-to-G/C-to-T libraries, inspect residual substitutions per aligned
cycle with `python tests/check_ends.py genome/sample.bam genome.fa R` (use
`F` for sense R1). Negative indices count from the read end. Compare UMI
capture separately from insert trimming. ECLIP10 captures ten bases and
masks one additional base. The README template captures six and masks four.
Keep the raw input denominator when comparing templates.
