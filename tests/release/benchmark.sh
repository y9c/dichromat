#!/usr/bin/env bash
set -euo pipefail
[[ "$SHA" =~ ^[a-fA-F0-9]{64}$ ]]
curl --proto '=https' --proto-redir '=https' -fsSL --retry 3 "$URL" -o data.tar.xz
echo "$SHA  data.tar.xz" | sha256sum -c -
python3 -c 'import tarfile; tarfile.open("data.tar.xz").extractall("data", filter="data")'
bash tests/release/run.sh litmus.sif data results
{
    echo '~~~'
    cat results/results.tsv
    if [[ -f results/mixed/lengths.tsv ]]; then cat results/mixed/lengths.tsv; fi
    echo '~~~'
} >> "$GITHUB_STEP_SUMMARY"
