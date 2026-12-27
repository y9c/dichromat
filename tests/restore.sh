#!/usr/bin/env bash
set -euo pipefail
cd "${1:-.}"
sha256sum -c SHA256SUMS
tmp=$(mktemp -d .restore.XXXXXXXX)
trap 'rm -rf "$tmp"' EXIT
spring=$(command -v spring || true)
if [[ -z $spring ]]; then
    [[ $(uname -sm) == "Linux x86_64" ]] || { echo 'Install SPRING for this platform.' >&2; exit 1; }
    pkg=spring-1.1.1-h4ac6f70_3.tar.bz2
    if [[ -n ${SPRING_ARCHIVE:-} ]]; then
        cp "$SPRING_ARCHIVE" "$tmp/$pkg"
    else
        curl --fail --location --retry 3 "https://conda.anaconda.org/bioconda/linux-64/$pkg" -o "$tmp/$pkg"
    fi
    echo "a18b8417a87f5c4fadec1eccedfb475f0092db19e74eb5dc2bd4f7d8e3ecfcf8  $tmp/$pkg" | sha256sum -c -
    tar -xjf "$tmp/$pkg" -C "$tmp" bin/spring
    spring=$tmp/bin/spring
fi
tar -xJf refs.tar.xz
for reads in */sample.spring; do
    dir=${reads%/*}
    files=(R1.fq)
    if grep -q '  R2.fq$' "$dir/reads.sha256"; then files+=(R2.fq); fi
    "$spring" -d -i "$reads" -o "${files[@]/#/$tmp/}" -t 4
    (cd "$tmp" && sha256sum -c "../$dir/reads.sha256")
    for f in "${files[@]}"; do
        gzip -n -1 "$tmp/$f"
        mv "$tmp/$f.gz" "$dir/"
    done
done
