# LITMUS

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.18803090.svg)](https://doi.org/10.5281/zenodo.18803090)

**LITMUS: a unified pipeline for site-specific quantification of RNA modifications from conversion sequencing data**

**L**ibrary-aware **I**ntegrated **T**oolkit for RNA **M**odification quantification **U**sing **S**equencing

Litmus paper reveals a chemical change through a shift in color. In RNA
conversion sequencing, the readout is a change in the base observed at a
specific position. LITMUS counts those changes in the context of the
library design and the chemistry of the assay.

## How it works

1. **Prepare references and reads.** Trim the libraries and check read
   quality. Supply FASTA files directly or derive transcript sequences and
   exon coordinates from a genome and GTF with CoralSnake.
2. **Map in layers.** PrismAlign applies the conversion profile, reference
   channels and library orientation. The first layer with a passing hit
   claims each fragment. Only the remaining fragments reach later layers.
3. **Unify coordinates.** Sort and deduplicate each alignment set. For
   transcript-based runs, CoralSnake projects the alignments back onto
   genomic coordinates before the workflow combines them with genome hits.
4. **Count and report.** Count converted and unconverted bases by strand
   and site. Apply the configured filters, annotate retained sites and
   summarize coverage, sequence context and sample quality in HTML.

A site with 20 converted and 80 unchanged informative bases has an observed
conversion fraction of 20%. Whether that signal indicates a high or low
modification level depends on the assay. Report the conversion direction
and control measurements when estimating modification stoichiometry.

The example configurations cover a layered human workflow and a genome-only
bacterial workflow. Configure the chemistry and filters for each assay,
including GLORI, eTAM-seq, CAM-seq or RNA bisulfite sequencing.

## Migration from Dichromat

The project now lives at [y9c/litmus](https://github.com/y9c/litmus). Use
`./litmus` or `litmus.sif`. For the native BWA-MEM3 backend, change
`engine: bwa-mem2` to `engine: bwamem3` with `engine_kind: backend` and start with a fresh index directory.
The Linux image requires x86-64 with AVX2.

## 📋 Requirements

To run this pipeline, you need the following installed on your host system:
*   **Apptainer** (or Singularity)
*   **Snakemake** (>= 8.0 recommended, optional)

## 🚀 Quick Start

### 1. Get the Container

> [!TIP]
> **Option 1 — Build from GHCR:**
> ```bash
> apptainer build litmus.sif docker://ghcr.io/y9c/litmus:latest
> ```
> **Option 2 — Download the nightly SIF:**
> ```bash
> wget https://github.com/y9c/litmus/releases/download/nightly-build/litmus.sif
> ```
> Then run with any SIF:
> ```bash
> apptainer run -B /data litmus.sif -c config.yaml -j 48
> ```
>
> (Option 1, GHCR `latest`, reflects the most recent build pushed to the registry, typically the latest `main` push.)

### 2. Configure Your Run

Create a `config.yaml` with your references and samples. If using Method A below, include the `container` path to your SIF:

<details>
<summary>▼ Click to see the example configuration</summary>

```yaml
# Container image path
container: "./litmus.sif"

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

### Mapping and coordinate conversion

The image pins [PrismAlign 0.6.7](https://pypi.org/project/prismalign/0.6.7/)
for alignment and [CoralSnake e52be51](https://github.com/y9c/coralsnake/commit/e52be51e7d001a62778fd29d57d548d937ccb383)
for transcript preparation, coordinate conversion, RNA-seq QC, annotation,
metagene profiles and sequence logos. The latter includes fixes for unnumbered
exons, Polars 1.33 and MD reversal on Python 3.12. Installing the unpatched
CoralSnake 0.3.2 release omits those fixes.

The workflow writes the ordered layers to `mapping.generated.yaml`. Set
`mapping.library` to `F`, `R` or `U` for sense, antisense or unstranded R1.
Set `ref_strand` separately on each layer. Use `mapping.max_hits` to limit
reported alignments. A single reported alignment may still be ambiguous.
LITMUS sorts each layer BAM downstream and converts the final unmapped
BAM into separate gzipped FASTQs.

### Genome BAM

The workflow writes `genome/<sample>.bam` and its BAI. To stop after
alignment and deduplication, request that BAM as the Snakemake target.
Genome site calling and RNA-seq QC use this same coordinate-sorted file.

```bash
apptainer run -B /data litmus.sif -c config.yaml -j 8 genome/sample1.bam
```

Replace `sample1` with a key from `samples`.

For a layer with `liftover: genome`, CoralSnake projects the alignment through
the annotated exons. The genome CIGAR includes intronic skips. The original
transcript alignment is stored in `TX:Z`, for example `tx1,+80,40M`.
Fields are transcript ID, read orientation on the transcript followed by
the zero-based leftmost transcript position, and original CIGAR. Gene ID
(`GX`) and name (`GN`) are included when available. These are source
annotations, not an enumeration of compatible isoforms. Direct genome
alignments receive no inferred transcript. Multiple reported placements
remain separate records. Deduplication still occurs within each layer.

The report shows observed base conversions. Estimating the fraction of
modified molecules requires the conversion direction, efficiency and
background specific to the assay. Compare rates only after matching filters
and denominators.

Run `make test` with the container tools on PATH to check single- and
paired-end mapping, transcript projection and site reports. Run
`make package` to create a versioned source archive and SHA-256 checksum
from the current commit. See [DEVELOP.md](DEVELOP.md) for coverage.

### 3. Run the Pipeline

There are two primary ways to execute the pipeline, depending on your environment:

#### Method A: Host-Controlled (Recommended for HPC)
In this mode, Snakemake runs on your host and manages the container execution for each rule.
*   **Pros**: Full flexibility for cluster integration (Slurm, LSF, etc.) and better resource management.
*   **Command**:
    ```bash
    # Using the default config.yaml in the project directory:
    ./litmus --batch your_batch_name

    # Or with a custom config:
    ./litmus --batch your_batch_name --config /path/to/config.yaml
    ```

#### Method B: Container-Controlled (Zero Setup)
In this mode, you run the container directly, which internally executes Snakemake.
*   **Pros**: Portable and requires zero host-side configuration (except Apptainer).
*   **Command**:
    ```bash
    apptainer run -B /data litmus.sif -c config.yaml -j 48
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
