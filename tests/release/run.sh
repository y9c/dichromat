#!/usr/bin/env bash
set -euo pipefail
sif=$(realpath "$1")
root=$(realpath "$2")
scripts=$(realpath "$(dirname "$0")")
out=$(realpath -m "$3")
mkdir -p "$out"
(cd "$root" && sha256sum -c SHA256SUMS)
printf 'sample\traw\tclean\tmapped\tmapped_pct\ttarget\tcandidates\n' > "$out/results.tsv"
for sample in hp ubs etam cam mixed; do
    mkdir "$out/$sample"
    cd "$out/$sample"
    cp "$root/$sample/config.yaml" .
    opts=(--cleanenv -B "$root:/benchmark:ro" -B "$scripts:/checks:ro" -B "$PWD:/run-data" --pwd /run-data)
    if [[ $sample == mixed ]]; then
        cp "$root/mixed/truth" .
    fi
    /usr/bin/time -f '%e %M' -o metrics apptainer run "${opts[@]}" "$sif" -c config.yaml -j "${THREADS:-4}"
    apptainer exec "${opts[@]}" "$sif" python /checks/by_length.py
    apptainer exec "${opts[@]}" "$sif" python /checks/score.py "$sample" >> "$out/results.tsv"
done
test "$(wc -l < lengths.tsv)" -eq 11
python3 "$scripts/figure.py" "$out" "${THREADS:-4}"
