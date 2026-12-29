# LITMUS benchmark data

[Six-library summary](benchmark.tsv) · [Counts by trimmed read length](by-length.tsv) · [Simulated precision and recall](lengths.tsv)

The [v0.6.0 figure](../figures/performance.svg) uses the [published SIF](https://github.com/y9c/litmus/releases/download/v0.6.0/litmus.sif) on four CPU cores per sample with data-v1 reads. Use the [ECLIP10 configuration](../../tests/release/cam.yaml) for 2BRL3. The five real libraries measure mapping yield. Only the simulation has known source coordinates for precision and recall.

[Download data-v1 · six libraries](https://github.com/y9c/litmus/releases/download/data-v1/litmus-data-v1.tar.xz) · [Dataset layout and scoring](../development.md#release-benchmark)

The [CountMut audit](https://github.com/y9c/litmus/actions/runs/52306638517) replayed the same six BAMs through 0.3.4 and 0.3.5. Default pileup rows matched across versions. Swapping Yc and Zc changed 957,024 alignment records but no site counts. The LITMUS gate uses Yf, Zf and NS. A [spliced overlap test](../../tests/test_countmut.py) checks both default and read-walk counting during image builds.

[CountMut 0.3.5 engine timings](countmut.tsv) cover six matched BAMs on one node with four threads. Round 0 warmed each engine. Across four alternating rounds, median total time was 24.61 s for pileup and 24.41 s for read-walk. All output hashes matched within each sample. These historical measurements apply to CountMut 0.3.5 only.

## Independent chr22 replay

[Raw counts](replay.tsv) use the same v0.6.0 SIF with 178,693 simulated, adapter-free pairs from 66 genes. This extra experiment uses forward R1, no deduplication, fixed Q40, 1% expected unconverted background and shared conversion across overlapping ends. It is separate from the six data-v1 timing runs. Both mates must match the chromosome, strand and every splice junction, with outer coordinates within 2 nt. Mapping precision uses complete primary pairs. Recall uses all input pairs.

Site precision uses all strand-specific q ≤ 0.05 calls against realized positive sites. Recall uses positive sites with at least 20 simulated molecules. Each overlapping pair counts once. Generate the row with `python tests/release/replay.py RESULTS 0.6.0` using the replay's mapping JSON, signed one-based truth table and SIF site report. The figure only includes a row matching the displayed version.
