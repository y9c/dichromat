# LITMUS benchmark data

[Six-library summary](benchmark.tsv) · [Counts by trimmed read length](by-length.tsv) · [Simulated precision and recall](lengths.tsv)

The [v0.5.3 figure](../figures/performance.svg) and [online reports](https://yech.xyz/litmus/) use the same [six-library run](https://github.com/y9c/litmus/actions/runs/52312683925) with the [published SIF](https://github.com/y9c/litmus/releases/download/v0.5.3/litmus.sif) and data-v1. The five real libraries measure mapping yield. Only the simulation has known source coordinates for precision and recall.

[Download data-v1 · six libraries](https://github.com/y9c/litmus/releases/download/data-v1/litmus-data-v1.tar.xz) · [Dataset layout and scoring](../development.md#release-benchmark)

The [CountMut audit](https://github.com/y9c/litmus/actions/runs/52306638517) replayed the same six BAMs through 0.3.4 and 0.3.5. Default pileup rows matched across versions. Swapping Yc and Zc changed 957,024 alignment records but no site counts. The LITMUS gate uses Yf, Zf and NS. A [spliced overlap test](../../tests/test_countmut.py) checks both default and read-walk counting during image builds.

[CountMut 0.3.5 engine timings](countmut.tsv) cover six matched BAMs on one node with four threads. Round 0 warmed each engine. Across four alternating rounds, median total time was 24.61 s for pileup and 24.41 s for read-walk. All output hashes matched within each sample. LITMUS uses pileup for its lower memory use on five of six libraries, including CAM (216 vs 731 MiB median peak RSS).
