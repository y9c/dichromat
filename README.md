# LITMUS

Run DNA and RNA sequencing workflows from FASTQ to an indexed genome BAM and an interactive QC report. For conversion assays, LITMUS also quantifies strand-specific signals at individual sites.

![One workflow for conventional RNA-seq and conversion assays](docs/figures/litmus-workflow.svg)

Five examples show how the same workflow handles DNA and RNA, including both forms of UBS-seq. Choose the references, mapping order and conversion rules in one YAML file. For standard RNA-seq, use unconverted reads and stop at the genome BAM.

## Run with one command

Download the [standalone SIF](https://github.com/y9c/litmus/releases/latest/download/litmus.sif), edit the [human](config.yaml) or [bacterial](config_ecoli.yaml) template and save it as `config.yaml`. With Apptainer on x86-64 Linux (AVX2), mount your data directory and run:

```bash
apptainer run -B /data litmus.sif -c config.yaml -j 8
```

Open `report.html` offline to inspect quality by cycle, fragment retention, job resources and candidate sites by depth and unconverted fraction.

## Performance

![Mapping by length, simulation precision and recall, seconds per million reads and peak memory](docs/figures/performance.svg)

[Explore six reports](https://yech.xyz/litmus/) · [Accuracy by length](https://yech.xyz/litmus/mixed.html#length) · [Download data-v1](https://github.com/y9c/litmus/releases/download/data-v1/litmus-data-v1.tar.xz) · [Scoring](docs/development.md#release-benchmark)
