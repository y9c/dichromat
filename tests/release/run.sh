#!/usr/bin/env bash
set -euo pipefail
sif=$(realpath "$1")
root=$(realpath "$2")
scripts=$(realpath "$(dirname "$0")")
out=$(realpath -m "$3")
mkdir -p "$out"
(cd "$root" && sha256sum -c SHA256SUMS)
printf 'sample\traw\tclean\tmapped\tmapped_pct\ttarget\tcandidates\tq05\n' > "$out/results.tsv"
samples=(hp dna ubs etam cam mixed)
if [[ -n "${LIBRARY:-}" ]]; then
    [[ "$LIBRARY" =~ ^(hp|dna|ubs|etam|cam|mixed)$ ]]
    samples=("$LIBRARY")
fi
for sample in "${samples[@]}"; do
    mkdir "$out/$sample"
    cd "$out/$sample"
    if [[ $sample == cam ]] && ! cmp -s "$root/cam/config.yaml" "$scripts/cam.yaml"; then
        echo "CAM configuration differs from the validated ECLIP10 preset" >&2
        exit 1
    fi
    cp "$root/$sample/config.yaml" .
    opts=(--cleanenv -B "$root:/benchmark:ro" -B "$scripts:/checks:ro" -B "$PWD:/run-data" --pwd /run-data)
    if [[ $sample == mixed ]]; then
        cp "$root/mixed/truth" .
    fi
    /usr/bin/time -f '%e %M' -o metrics apptainer run "${opts[@]}" "$sif" -c config.yaml -j "${THREADS:-4}" || {
        tail -n 100 litmus_LOG_*.txt >&2 || true
        exit 1
    }
    apptainer exec "${opts[@]}" "$sif" python /checks/by_length.py
    apptainer exec "${opts[@]}" "$sif" python /checks/score.py "$sample" | tee stats.tsv >> "$out/results.tsv"
    if [[ $sample == mixed ]]; then test "$(wc -l < lengths.tsv)" -eq 11; fi
done
if [[ -n "${LIBRARY:-}" ]]; then exit 0; fi
python3 "$scripts/figure.py" "$out" "${THREADS:-4}"
