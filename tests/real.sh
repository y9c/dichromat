#!/usr/bin/env bash
set -euo pipefail
sif=$(realpath "${1:?Provide a LITMUS SIF and a fixture directory}")
root=$(realpath "${2:-.}")
bash "$(dirname "$0")/restore.sh" "$root"
for config in "$root"/*/config.yaml; do
    (
        cd "$(dirname "$config")"
        sample=$(basename "$PWD")
        apptainer run --cleanenv -B "$root" "$sif" -c config.yaml -j 8
        apptainer exec --cleanenv -B "$root" "$sif" samtools quickcheck "genome/$sample.bam"
        test -s report.html
        gzip -dc report_sites/sites.tsv.gz | awk 'END {exit NR < 2}'
        test -s report_sites/filtered.annotated.tsv
    )
done
