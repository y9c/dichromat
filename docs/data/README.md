# LITMUS benchmark data

[Six-library summary](benchmark.tsv) · [Counts by trimmed read length](by-length.tsv) · [Simulated precision and recall](lengths.tsv)

The [v0.6.0 figure](../figures/performance.svg) uses the [published SIF](https://github.com/y9c/litmus/releases/download/v0.6.0/litmus.sif) on four cores per sample. It combines five real data-v1 libraries with the independent chr22 simulation. The original data-v1 simulation remains a regression control. Use the [ECLIP10 configuration](../../tests/release/cam.yaml) for 2BRL3. The five real libraries measure mapping yield. Only the simulation has known source coordinates for precision and recall.

[Download data-v1 · six libraries](https://github.com/y9c/litmus/releases/download/data-v1/litmus-data-v1.tar.xz) · [Dataset layout and scoring](../development.md#release-benchmark)

The [CountMut audit](https://github.com/y9c/litmus/actions/runs/52306638517) replayed the same six BAMs through 0.3.4 and 0.3.5. Default pileup rows matched across versions. Swapping Yc and Zc changed 957,024 alignment records but no site counts. The LITMUS gate uses Yf, Zf and NS. A [spliced overlap test](../../tests/test_countmut.py) checks both default and read-walk counting during image builds.

[CountMut 0.3.5 engine timings](countmut.tsv) cover six matched BAMs on one node with four threads. Round 0 warmed each engine. Across four alternating rounds, median total time was 24.61 s for pileup and 24.41 s for read-walk. All output hashes matched within each sample. These historical measurements apply to CountMut 0.3.5 only.

## Independent chr22 replay

[Raw counts](replay.tsv) use the same v0.6.0 SIF with 263,626 simulated, adapter-free pairs from 100 chr22 genes. The simulation uses 10, 15, 45 and 30 genes with median per-A molecule depths of [1, 10), [10, 20), [20, 50) and ≥50, respectively. Sampling balances transcript length and exon count within each band and favors well-covered genes. This is a depth-enriched benchmark, not a population estimate. This extra experiment uses forward R1, no deduplication, fixed Q40, 1% expected unconverted background and shared conversion across overlapping ends. It is separate from the six data-v1 timing runs. Both mates must match the chromosome, strand and every splice junction, with outer coordinates within 2 nt. Mapping precision uses complete primary pairs. Recall uses all input pairs.

Site precision uses all strand-specific q ≤ 0.05 calls against realized positive sites. Recall uses positive sites with at least 20 simulated molecules. Each overlapping pair counts once. Generate the row with `python tests/release/replay.py RESULTS 0.6.0 docs/data/replay-sites.tsv` using the replay's mapping JSON, signed one-based truth table and SIF site report. Use `python tests/release/figure.py --readme` to rebuild the figure from these versioned tables.

The [uncapped yield table](replay-yield.tsv) groups R1 by measured length, including tails below 20 and above 149 nt. In the [paired cap experiment](replay-lengths.tsv), each mate contributes its first min(cap, original length) bases. Every run uses the same 263,626 pairs. Both depth and the number of modified molecules are recalculated from the union of the two exposed intervals. The plotted values are independent pipeline runs on overlapping inputs. Mapping totals and site heatmaps come from a separate uncapped run. Do not pool the ten caps.

[Site heatmaps](replay-sites.tsv) use inclusive lower bounds. Precision groups calls by reported depth and observed unconverted A fraction so false positives stay in the denominator. Recall groups true sites by simulated molecule depth and realized methylated fraction. Matching cells therefore describe different populations. A cell marked n=0 has no denominator.
