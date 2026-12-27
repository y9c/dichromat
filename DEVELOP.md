# LITMUS developer guide

This document provides instructions for maintaining, building, and publishing the LITMUS pipeline components.

## 🛠 Building the Docker Image

The LITMUS pipeline uses a multi-stage Docker build to package all dependencies (`samtools`, `hisat-3n`, `countmut`, etc.).

### Build Locally
```bash
make docker-build
```
This creates `litmus:latest` and tags it with the version found in the `VERSION` file.

## 🚀 Publishing to GitHub Container Registry (GHCR)

The image is hosted at `ghcr.io/y9c/litmus`.

### 1. Login to GHCR
You will need a GitHub Personal Access Token (PAT) with `write:packages` scope.
```bash
echo $CR_PAT | docker login ghcr.io -u y9c --password-stdin
```

### 2. Push Image
```bash
make docker-push
```

## 📦 Apptainer Conversion

To generate an Apptainer `.sif` image for cluster use from the local Docker daemon:
```bash
make sif
```

SIF builds use Zstandard with 256 KiB blocks. Use
`make sif SIF_COMPRESSION="-comp gzip"` for older systems or
`make sif SIF_COMPRESSION="-comp xz -b 512K -Xbcj x86"` for the smallest image.

[Compression benchmark](https://github.com/y9c/litmus/actions/runs/52111050106)
on one Ubuntu runner. Values are median seconds over six rotated runs,
including container startup. Mapping uses 30,000 synthetic 75 nt fragments
per layout, two threads and prebuilt indexes. Sorted SAM records matched
across all three images for each layout.

| Image | MiB | Imports | Single-end | Paired-end |
| --- | ---: | ---: | ---: | ---: |
| v0.2.0 gzip | 228.4 | 3.71 | 3.46 | 18.63 |
| Slim XZ | 138.3 | 9.23 | 5.50 | 20.74 |
| Slim Zstandard | 161.1 | 3.93 | 3.74 | 18.91 |

Run **SIF comparison** manually in Actions to compare v0.2.0 with
two repacks of the current nightly image.


To submit a build job to a SLURM cluster (converts Dockerfile to `.def` and builds `.sif`):
```bash
make build
```

## 📜 Versioning
Update the `VERSION` file in the root directory before publishing a new release.
```bash
echo "0.1.1" > VERSION
```

## Reproducing the integration checks

Run `make test` at the repository root with the tools pinned in Dockerfile
and samtools on PATH. Each script creates disposable synthetic inputs.

| Script | Checks |
| --- | --- |
| test_mapping.py | Native BWA, SE and PE, absolute and fractional mismatch limits, unmapped FASTQ routing |
| test_liftover.py | Multi-FASTA preparation, unnumbered GTF exons, transcript-to-genome CIGAR, sorted and indexed BAM |
| test_reports.py | Metagene and sequence logo exports, two independent enrichment panels, header-only input |

These are integration checks. Trimming, full-scale external aligner runs and
site-level biological accuracy require separate datasets. The image builds
use Docker BuildKit. The source archive from `make package` contains only
committed files. The container and SIF include the runtime dependencies.
