# LITMUS

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.18803090.svg)](https://doi.org/10.5281/zenodo.18803090)

LITMUS uses RNA conversion sequencing to quantify m⁶A, m⁵C and other modification
signals at individual sites. It produces an indexed genome BAM, strand-specific
counts, annotated sites and sample QC reports.

![Human workflow from trimmed FASTQ reads through layered mapping and transcript projection to site counts](docs/figures/litmus-workflow.svg)

[CutSeq](https://github.com/y9c/cutseq) trims adapters.
[PrismAlign](https://pypi.org/project/prismalign/) assigns each fragment to the first
layer where it passes the filters. By default, [markdup](https://github.com/y9c/markdup)
deduplicates each layer separately. [CoralSnake](https://github.com/y9c/coralsnake)
projects transcript hits onto the genome and preserves their transcript coordinates.
[countmut](https://github.com/y9c/countmut) counts conversions at each site by strand.

## Quick start

Use Apptainer on x86-64 Linux with AVX2. The image includes Snakemake.

```bash
base=https://github.com/y9c/litmus/releases/download/v0.2.4
curl -fLO "$base/litmus.sif"
curl -fLO "$base/litmus.sif.sha256"
sha256sum -c litmus.sif.sha256
```

Alternatively, build from [GHCR](https://github.com/y9c/litmus/pkgs/container/litmus) with `apptainer build litmus.sif docker://ghcr.io/y9c/litmus:0.2.4`.

Choose a template and save it as `config.yaml`. Replace the reference and
read paths, then set the adapter and conversion profile for your assay.

| Template | Mapping order |
| --- | --- |
| [Human](config.yaml) | Contamination → genes → transcripts → genome |
| [E. coli](config_ecoli.yaml) | Genome only |

Run from the directory containing your configuration. Bind the directory
containing your data in place of `/data`.

```bash
apptainer run -B /data litmus.sif -c config.yaml -j 8
```

To stop after mapping and produce the indexed BAM for `sample1`, run:

```bash
apptainer run -B /data litmus.sif -c config.yaml -j 8 genome/sample1.bam
```

## Configuration

Set `pileup_ct: true` for C→T site counts and motif reports. The default is A→G.

Each `mapping.layers` key needs a matching `reference` entry. Set
`mapping.library` to `F`, `R` or `U` for sense, antisense or unstranded R1.
For paired-end libraries, include both reads in the same entry. Omit `R2`
for single-end libraries. Choose the strand after trimming.

For the 2BRL3 CAM-seq test set, use `mapping.library: R` and this sample setting.
It keeps the original six-base R2 UMI and masks four adjacent bases, including
three with excess mismatches. Check the library design before reusing it.

```yaml
adapter: ACACGACGCTCTTCCGATCTXX-XXXXNNNNNNAGATCGGAAGAGCACACGTC
```

A separate example for paired TAKARA reads follows.

```yaml
samples:
  sample1:
    adapter: TAKARAV3
    data:
      - R1: /data/sample1_R1.fq.gz
        R2: /data/sample1_R2.fq.gz
```

## Results

Open `report.html` offline. The overview tracks input through trimming,
layer assignment, deduplication and site filtering. Mapping uses trimmed
fragments as its denominator. Target retention counts R1 or single reads
against raw input. The overview plots trimmed read length and cycle quality by end. Insert
sizes use high-quality pairs in one exon with positive fragment length.
Open the QC tabs for cycle coverage, base composition and adapter profiles.
Falco flags can reflect conversion chemistry. Interpret tail quality with the
number of reads reaching that cycle.

| Output | Contents |
| --- | --- |
| `genome/<sample>.bam` and `.bam.bai` | Genome alignments and index |
| `report_reads/` | Trimming, mapping and unmapped-read reports |
| `report_sites/sites.tsv.gz` | Per-site conversion counts |
| `report_sites/filtered.annotated.tsv` | Filtered sites with annotations |

With `liftover: genome`, projected reads retain their original transcript
alignment in `TX`. For example, `TX:Z:tx1,+80,40M` means transcript `tx1`,
forward strand, zero-based start 80 and original CIGAR `40M`. When available,
`GX` and `GN` give the gene ID and name. Direct genome hits receive no inferred
transcript assignment.

Interpret conversion fractions using the assay’s conversion direction,
efficiency and background controls. The RNA background filter has not been
validated for DNA 4mC. Treat those results as workflow checks only.

[Default settings](default.yaml) · [Development](docs/development.md)
