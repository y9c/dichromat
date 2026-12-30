# LITMUS

<p align="center">
  <img src="docs/figures/litmus.svg" width="400" alt="A litmus strip turns blue in a base. A DNA duplex opens into a single strand and a quantitative trace.">
</p>

Turn DNA and RNA sequencing reads from FASTQ files into an indexed genome BAM and an interactive QC report. LITMUS (**L**ibrary-aware **I**ntegrated **T**oolkit for RNA **M**odification quantification **U**sing **S**equencing) also quantifies strand-specific signals at individual sites in conversion assays.

![One workflow for conventional RNA-seq and conversion assays](docs/figures/litmus-workflow.svg)

Five examples show how the same workflow handles DNA and RNA, including both forms of UBS-seq. Choose the references, mapping order and conversion rules in one YAML file. For standard RNA-seq, use unconverted reads and stop at the genome BAM.

## Run with one command

Download the [standalone SIF](https://github.com/y9c/litmus/releases/latest/download/litmus.sif), edit the [human](config.yaml) or [bacterial](config_ecoli.yaml) template and save it as `config.yaml`. With Apptainer on x86-64 Linux (AVX2), mount your data directory and run:

```bash
apptainer run -B /data litmus.sif -c config.yaml -j 8
```

Open `report.html` offline to inspect quality by cycle, fragment retention, job resources and candidate sites by depth and unconverted fraction.

## Performance

![Mapping yield, time and memory, plus mapping and site detection precision and recall](docs/figures/performance.svg)

The LITMUS 0.6.0 benchmark replays 263,626 pairs from 100 chr22 genes enriched for higher coverage (median read length 55 nt). The curves vary the read length cap. Mapping totals and m⁶A heatmaps use the original lengths. Precision includes all site calls. Recall covers true sites with at least 20 simulated molecules.

[Explore data-v1 reports](https://yech.xyz/litmus/) · [Accuracy by read length](docs/data/replay-lengths.tsv) · [Site counts](docs/data/replay-sites.tsv) · [Download data-v1](https://github.com/y9c/litmus/releases/download/data-v1/litmus-data-v1.tar.xz) · [Scoring](docs/development.md#release-benchmark)

### Site confidence

`report_sites/filtered.tsv` gives the observed fraction, motif and GC background, fit status, one-sided [beta-binomial P](docs/site-model.md) and BH-adjusted q per library. `filtered.q05.tsv` retains sites passing q ≤ 0.05 in at least one library. Correction covers all positions with depth >10 per library. Screened-out sites count as P = 1 and fallback fits have no q. These model-based estimates depend on background calibration.
