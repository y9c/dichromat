# Developing LITMUS

Start with the [Snakefile](../Snakefile) for the default targets and execution stages.
The [human](../config.yaml) and [E. coli](../config_ecoli.yaml) examples override
[packaged defaults](../default.yaml). Keep sample data outside the checkout.

| Directory | What belongs here |
| --- | --- |
| [workflow](../workflow) | Shared configuration in `common.smk` and Snakemake rules grouped by stage |
| [src](../src) | Python tools for projection, site tables and reports |
| [docker](../docker) | Container entrypoint, installed as `/pipeline/entrypoint` |
| [tests](../tests) | Synthetic integration checks for mapping, projection, counts and reports |
| [docs/figures](figures) | README illustrations |

## Test and build

Use the [container dependency pins](../docker/requirements.txt) and put samtools
on PATH. Run from the repository root.

```bash
make test
make docker-build
make sif
make package
```

`make test` runs `python -m tests` in temporary sample directories. Docker
runs the same suite through a BuildKit mount so test files stay out of the image.
The nightly build repeats the suite inside the compressed SIF.

`make sif` requires Apptainer and the local Docker image. It writes
`dist/litmus.sif` using Zstandard with 256 KiB blocks. For older clusters use
`make sif SIF_COMPRESSION="-comp gzip"`. See the
[compression comparison](https://github.com/y9c/litmus/actions/runs/52111050106).

`make package` archives committed files and writes a SHA-256 checksum in
`dist/`. Keep the Snakefile and its workflow directory together.
See [build and publication](../.github/workflows/README.md) for release triggers.

## CPU budget

The container takes the smallest of the CPU affinity mask size, the visible cgroup v2
quota (rounded down to whole cores, minimum one), a positive `SLURM_CPUS_PER_TASK`
and 16. Pass `-j N` to set a workflow budget explicitly. Snakemake can run independent
rules together and scales each request down to the available budget.

| Task | 4 cores | 16 cores |
| --- | ---: | ---: |
| PrismAlign with default mapping block | 4 | 16 |
| CutSeq | 4 | 8 |
| Pretrimmed input copy per mate | 1 | 1 |
| Per-layer sort or combine | 4 | 8 |
| Combined BAM statistics | 2 | 4 |
| Direct paired projection alongside transcript sorting | 4 | 8 |
| Projection after layer processing | 4 | 16 |
| RNA QC | 4 | 8 |
| CountMut per view | 4 | 4 |
| Sample join, site merge or filtering | 4 | 8 |

The paired QC and filtered count views can run alongside RNA QC (4 + 4 + 8).
A single input stream, uneven genomic coverage and the final merge can limit
parallelism. By default PrismAlign requests the Snakemake core budget. Set `mapping.threads` to limit each mapping job. Snakemake caps requests at the overall budget.
These are scheduling requests. Helper threads, subprocesses and library thread pools
can make observed thread counts differ. For paired reads on a memory-limited node,
start with `-j 4`. To keep several libraries in flight with a larger budget, set
`threads: 4` in the `mapping` block. Check overlapping jobs before raising
the limit.

With four cores, the paired MK screen splits regular FASTQ inputs into two
ordered ranges when the intermediate layers use BWA3 and genome rescue uses
HISAT-3N. The human template uses reverse ECLIP10 pairs. Set the library
orientation and adapter to match the actual preparation. The archived CAM
fixture retains its original HISAT-3N screen for comparisons across releases.

For a single paired run without duplicate removal or exact-pair resolution,
projection consumes adjacent mates directly from the mapper. Other paired
inputs are collated by name after layer processing. Projected records are
sorted in genome coordinates before indexing. Layer sorting targets 384 MiB for four to eight threads.
With 16 cores, projection after layer processing uses ten workers, a stream coordinator
and a final sort with four extra threads. The final sort requests 51 MiB
per thread at 16 allocated sorting and projection cores, 64 MiB at four to eight cores and 120 MiB below four. Compression,
merge buffers and concurrent projection workers require additional memory.
Allow temporary disk space for sorted runs. RNA QC uses up to eight workers
on BAI-indexed BAMs. CoralSnake reconciles mate observations across scan
boundaries before reporting fragment lengths.

## Private regression data

Extract the verified fixture archive into a fresh directory. On an allocated
Linux node run `bash tests/real.sh /path/to/litmus.sif /path/to/fixtures`.
The runner verifies the manifest and restored FASTQs, then checks BAM integrity,
site tables and reports. These are smoke tests, not estimates of accuracy.

SPRING is only needed on the host during restoration. If it is absent on
Linux x86-64, the runner downloads a checksum-pinned Bioconda package to
temporary storage. For offline runs set `SPRING_ARCHIVE` to the absolute path
of `spring-1.1.1-h4ac6f70_3.tar.bz2`. Keep reads and results outside Git.

For paired A-to-G/C-to-T libraries, inspect residual substitutions per aligned
cycle with `python tests/check_ends.py genome/sample.bam genome.fa R` (use
`F` for sense R1). Negative indices count from the read end. Compare UMI
capture separately from insert trimming. The CAM benchmark uses `tests/release/cam.yaml` for 2BRL3. ECLIP10 captures
ten R2 bases and masks the next base. The mixed simulation uses ECLIP6.
Keep the raw input denominator when comparing templates.

## Regression checks

Run `python -m tests` in the build environment. This includes sparse site
probabilities at the depth cutoff, overlapping mates, negative-strand
projection and report generation. To isolate the site model, run
`python -m pytest tests/test_background.py`.

For a mapping change, compare primary coordinates and mate flags before
inspecting secondary candidates. Compare the uncompressed pileup and the
sorted filtered table separately. If either changes, inspect the affected
coordinates, depths and unconverted counts. A matching number of sites
alone does not establish equivalence.

## Release benchmark

The **By length** tab links to joint counts in `alignment.tsv`. Each observation is a primary R1 or single-end alignment to a transcript or genome before deduplication. NS counts unexpected substitutions. Missing NS and unavailable MAPQ are excluded from their respective percentages.

Tags matching vX.Y.0 run the benchmark on the newly built SIF before the GitHub release. Patch tags require a manual Release dispatch against the tag and run the same checks. Set both repository variables `BENCHMARK_URL` (HTTPS tar.xz) and `BENCHMARK_SHA256`. Missing settings or a checksum mismatch stop publication. Run [Benchmark published SIF](https://github.com/y9c/litmus/actions/workflows/benchmark.yml) on main to test the highest stable semantic release and highest numbered data archive in six parallel jobs. Include only data cleared for distribution.

The six-library overview includes two UBS-seq libraries. The single-end RNA sample uses chr22. The paired-end DNA pilot (A7 BS, A7c) uses Lambda, pUC19 and synthetic controls. We sampled 100,000 pairs per library with seed 20261228. The PE78 library A7c covers more length bins than PE61 D3 and D4, with a higher clean R1 target rate and broader pUC19 coverage than PE78 A7d. Most A7c reads are 70–79 nt after trimming. This is a workflow example, not an independent accuracy test. The DNA sample is in `dna/` and the RNA sample is in `ubs/`.

The data-v1 archive root contains `refs/` and six directories named `hp`, `dna`, `ubs`, `etam`, `cam`, and `mixed`. Each contains a single-sample config.yaml with input paths under `/benchmark`. The runner uses each archived configuration and checks that CAM matches the [ECLIP10 preset](../tests/release/cam.yaml) byte for byte. Include reference indexes such as refs/k.fa.fai for read-only access. The mixed config uses /benchmark/mixed/R1.fq and /benchmark/mixed/R2.fq, ECLIP6 and forward CAM. Package its reads and truth together, generated with tests/release/simulate.py from refs/k.fa and decompressed before archiving. Run locally with a fresh output path.

```bash
bash tests/release/run.sh litmus.sif data results
```

Mapping rate uses clean inputs. The mixed benchmark counts a pair as correct only if the reference, strand and both endpoints (±2 nt) match for each mate. Recall uses every generated pair. Precision includes every pair with a mapped primary, including orphans. The release job checks aggregate precision and recall against the previous baseline. The Pages job also publishes per-library HTML reports.

The README figure and Pages reports use the same run, with four threads per library. The RNA UBS and CAM-seq subsets use chr22. The DNA 4mC sample is a candidate control for workflow testing only. Its modification status and the RNA background filter have not been validated for DNA. Real mapping rates measure coverage, not accuracy. The mixed E. coli simulation uses 96% A→G, 10% C→T and 2% random substitutions. The mixed library starts with 6,000 pairs per length. The heatmap groups clean R1s into 10 nt bins after trimming. Its numerator counts primary R1 alignments in transcript and genome layers. R2-only placements do not count. The bars scale to the largest bin in each row. The independent accuracy table uses simulated source lengths before trimming. The orange dot flags bins below 500 clean reads for context. It does not filter reads.

Simulation scoring counts a pair as called if either mate has a primary mapped record in the genome BAM. A correct pair needs both mates on the expected reference and strand, with both boundaries within 2 nt of their simulated coordinates. Precision divides correct pairs by called pairs. Recall divides correct pairs by all input pairs, including trimming losses. Overall rates pool counts across lengths.

Assay background includes [APOBEC3A](https://www.sciencedirect.com/org/science/article/pii/S2041652023009641), [UBS-seq](https://www.nature.com/articles/s41587-023-02034-w), [eTAM-seq](https://pmc.ncbi.nlm.nih.gov/articles/PMC10625715/) and [CAM-seq](https://polsky.uchicago.edu/technologies/24-t-220/).

Seconds per million reads equals elapsed workflow seconds × 1,000,000 divided by raw FASTQ records. Each pair contributes two records for DNA UBS-seq, CAM-seq, eTAM-seq and simulation. The DNA 4mC and RNA UBS-seq inputs are single-end. The measured wall time includes startup, indexing and report generation. It is an amortized cost for the given dataset size.

## Exact paired placements

To evaluate transcript ambiguity, set top-level `resolve_exact_pairs: true` in a source build. This optional projection step operates on paired transcript BAMs before genome sorting. It requires matching transcript FASTA and annotation stems. Direct genome alignments bypass it. It does not change MAPQ or count multiply reported fragments as unique.

A proper pair with MAPQ zero on both ends may move only if its entire reference fragment (25–1000 nt) matches a single position among supported transcripts. The source must have fewer than 10 primary R1 anchors at MAPQ 10–254. The alternative needs at least 10 anchors and at least 100 times the source support. Repetitive seeds are skipped. This is an expression prior, not proof of origin. It can favor an abundant paralog over a rare true transcript. Keep disabled for allele-specific studies. Benchmark on independent libraries before changing the default.
