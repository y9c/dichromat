# dichromat

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.18803090.svg)](https://doi.org/10.5281/zenodo.18803090)

`dichromat` is a general, containerized pipeline for conversion sequencing of RNA modifications (e.g., eTAM-seq, CAM-seq, GLORI, BS-seq). It handles everything from competitive mapping to site-calling and aggregated reporting.

## 📋 Requirements

To run this pipeline, you need the following installed on your host system:
*   **Apptainer** (or Singularity)
*   **Snakemake** (>= 8.0 recommended, optional)

## 🚀 Quick Start

### 1. Get the Container

> [!TIP]
> **Option 1 — Build from GHCR:**
> ```bash
> apptainer build dichromat.sif docker://ghcr.io/y9c/dichromat:latest
> ```
> **Option 2 — Download the nightly SIF:**
> ```bash
> wget https://github.com/y9c/dichromat/releases/download/nightly-build/dichromat.sif
> ```
> **Option 3 — Zenodo mirror (China-friendly):**
> ```bash
> wget -O dichromat.sif "https://zenodo.org/api/records/18859539/files/dichromat.sif/content"
> ```
>
> Of the two `wget` options:
> - **Option 2 (GitHub nightly-build)** reflects every push to `main`. Always the freshest development build.
> - **Option 3 (Zenodo)** is updated **only when a release tag (`v*`) is pushed**, and each tag creates a new Zenodo version (v1, v2, ...). It is the **stable-release** source; use Option 2 for the latest development build.
>
> Then run with any SIF:
> ```bash
> apptainer run -B /data dichromat.sif -c config.yaml -j 48
> ```
>
> (Option 1, GHCR `latest`, reflects the most recent build pushed to the registry, typically the latest `main` push.)

### 2. Configure Your Run

Create a `config.yaml` with your references and samples. If using Method A below, include the `container` path to your SIF:

<details>
<summary>▼ Click to see the example configuration</summary>

```yaml
# Container image path
container: "./dichromat.sif"

# One entry for each layer in the default mapping configuration
reference:
  - key: contamination
    fa: ["/data/ref/contamination.fa"]
    mutation: false
  - key: genes
    fa: ["/data/ref/rRNA_tRNA.fa"]
  - key: transcript
    gtf: /data/ref/GRCh38.gtf
    liftover: genome
  - key: genome
    fa: /data/ref/GRCh38.fa
    gtf: /data/ref/GRCh38.gtf
    hisat3n: /data/ref/index/GRCh38.3n

samples:
  sample1:
    adapter: TAKARAV3  # choose the cutseq scheme matching your library
    data:
      - R1: /data/sample1_R1.fq.gz
        R2: /data/sample1_R2.fq.gz
```

</details>

### Mapping with PrismAlign

Snakemake writes the `mapping` block to `mapping.generated.yaml` and runs
`prismalign -p mapping.generated.yaml`. Each layer key needs a reference.
See [default.yaml](default.yaml) for the four-layer cascade and
[config_ecoli.yaml](config_ecoli.yaml) for a genome-only MK example.
Replace the example paths before running. A custom `mapping` replaces the
entire block. Snakemake limits `mapping.threads` to the available cores,
then passes the allocation to one aligner process.

To allow up to 3% unexpected substitutions, set this at the top level
of your run configuration.

```yaml
max_mismatch_ratio: 0.03
```

This replaces the default limit of two substitutions. Set `max_mismatches`
explicitly alongside the ratio to enforce both limits. A ratio of zero
allows only expected conversions and matches at substitution sites.
PrismAlign divides unexpected substitutions by the full length of the
scored read or the combined lengths of the scored mates. A layer's
`filter.max_nm_ratio` can tighten this limit. The top-level ratio takes
precedence over `mapping.max_mismatch_ratio`. The downstream
`countmut.max_sub` setting is independent.

The workflow sorts each layer BAM downstream and converts the final unmapped
BAM into separate gzipped FASTQs. To check these steps up to FASTQ extraction
with synthetic trimmed reads, run `python test_mapping.py` with Snakemake,
PrismAlign, pysam, PyYAML and samtools installed. The test uses native
bwamem and skips trimming, downstream sorting and site calling.

The image installs **[PrismAlign 0.4.2](https://pypi.org/project/prismalign/0.4.2/)**
from PyPI. The build checks that the native sequence extension loads and the
CLI starts. For standalone MK mapping, run
`prismalign -p MK -r ref.fa -o reads.bam reads.fq`. Dichromat uses the
generated YAML to preserve layer-specific filters and engine choices.

### 3. Run the Pipeline

There are two primary ways to execute the pipeline, depending on your environment:

#### Method A: Host-Controlled (Recommended for HPC)
In this mode, Snakemake runs on your host and manages the container execution for each rule.
*   **Pros**: Full flexibility for cluster integration (Slurm, LSF, etc.) and better resource management.
*   **Command**:
    ```bash
    # Using the default config.yaml in the project directory:
    ./dichromat.sh --batch your_batch_name

    # Or with a custom config:
    ./dichromat.sh --batch your_batch_name --config /path/to/config.yaml
    ```

#### Method B: Container-Controlled (Zero Setup)
In this mode, you run the container directly, which internally executes Snakemake.
*   **Pros**: Portable and requires zero host-side configuration (except Apptainer).
*   **Command**:
    ```bash
    apptainer run -B /data dichromat.sif -c config.yaml -j 48
    ```
    *(Note: Ensure you bind-mount your data folders using the `-B` flag as shown.)*

## 📊 Key Features
*   **Competitive Mapping**: Simultaneously align to transcriptome and masking references (rRNA, spike-ins).
*   **Fast Mutation Counting**: Uses `countmut` for ultra-fast, strand-aware processing.

## 📁 Output Structure
*   `report_reads/`: Mapping statistics and read-level QC dashboards.
*   `report_sites/`: Site-level analysis and motif dashboards. Output is `sites.tsv.gz` (and `filtered.tsv` after filtering).
*   `internal_files/`: Intermediate alignments and statistical summaries.

---

For detailed build and publishing instructions, see [DEVELOP.md](DEVELOP.md).

Developed by **Ye Chang** (yech1990@gmail.com)
