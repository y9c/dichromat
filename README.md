# LITMUS

<p align="center">
  <img src="docs/figures/litmus.svg" width="400" alt="A litmus strip turns blue in a base. A DNA duplex opens into a single strand and a quantitative trace.">
</p>

Turn DNA and RNA sequencing reads from FASTQ files into an indexed genome BAM and an interactive QC report. LITMUS (**L**ibrary-aware **I**ntegrated **T**oolkit for RNA **M**odification quantification **U**sing **S**equencing) also quantifies strand-specific signals at individual sites in conversion assays.

![One workflow for conventional RNA-seq and conversion assays](docs/figures/litmus-workflow.svg)

Five examples show how the same workflow handles DNA and RNA, including both forms of UBS-seq. Choose the references, mapping order and conversion rules in one YAML file. For standard RNA-seq, use unconverted reads and stop at the genome BAM.

## Run with one command

Download the [standalone SIF](https://github.com/y9c/litmus/releases/latest/download/litmus.sif), edit the [paired human CAM-seq](config.yaml) or [bacterial](config_ecoli.yaml) template and save it as `config.yaml`. With Apptainer on x86-64 Linux (AVX2), mount your data directory and run:

```bash
apptainer run -B /data litmus.sif -c config.yaml -j 4
```

Set `-j` to the total number of cores for the run. Snakemake shares this budget across concurrent steps. Omit `mapping.threads` for automatic allocation or set it to limit each mapping job. See the [CPU budget](docs/development.md#cpu-budget).

Open `report.html` offline to inspect quality by cycle, fragment retention, job resources and candidate sites by depth and unconverted fraction.

## Performance

[![Mapping yield, time, memory and paired mapping accuracy for the latest tested SIF](https://yech.xyz/litmus/performance.svg)](https://yech.xyz/litmus/)

The [release benchmark](https://yech.xyz/litmus/) runs five experimental libraries and one paired simulation on four cores with the archived data-v1 configurations. The figure updates after the published SIF completes all six runs. Mapping yield measures the fraction of clean reads reaching the target. The simulation tests both mates against known coordinates.

[Site precision and recall by depth and modification level](docs/figures/performance.svg) come from a separate [archived replay](docs/data/README.md#independent-chr22-replay) of 263,626 pairs from 100 genes. [Download data-v1](https://github.com/y9c/litmus/releases/download/data-v1/litmus-data-v1.tar.xz) · [Scoring](docs/development.md#release-benchmark)

### Site confidence

`report_sites/filtered.tsv` gives the observed fraction, motif and GC background, fit status, one-sided [beta-binomial P](docs/site-model.md) and BH-adjusted q per library. `filtered.q05.tsv` retains sites passing q ≤ 0.05 in at least one library. Correction covers all positions with depth >10 per library. Screened-out sites count as P = 1 and fallback fits have no q. These model-based estimates depend on background calibration.

A-based runs also produce two tables for validation. `filtered.adaptive.tsv` uses motif weights estimated from other genomic blocks and a weighted BH threshold of 0.01. This experimental selection can gain or lose sites relative to discovery. `filtered.priority.tsv` applies a fixed high-retention screen to discoveries. For low-occupancy analyses, keep the discovery table and check the [library-specific scores](docs/site-model.md).
