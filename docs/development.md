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
