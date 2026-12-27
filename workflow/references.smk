rule prepare_mapping:
    """Write the prismalign pipeline YAML from the config ``mapping`` block.

    The mapping layers are declared inline in config.yaml (single source of
    truth); this rule serialises them to the pipeline YAML file that the
    map_cascade rule passes to prismalign.  Keeping the layers in config (not
    a hand-maintained YAML) avoids drift between the two.
    """
    output:
        pipeline=PIPELINE_PATH,
    params:
        mapping=yaml.safe_dump(_mapping_cfg, sort_keys=False),
    benchmark:
        BENCHDIR / "prepare_mapping.benchmark.txt"
    run:
        import yaml as _yaml
        import os
        cfg = _yaml.safe_load(params.mapping)
        # Snakemake supplies the actual allocation via -t. Older PrismAlign
        # releases fall back to the YAML value when explicitly given -t 1.
        cfg["threads"] = 1
        cfg.setdefault("index_dir", "internal_files/ref/map_index")
        _dir = os.path.dirname(str(output.pipeline))
        if _dir:
            os.makedirs(_dir, exist_ok=True)
        with open(output.pipeline, "w") as _f:
            _yaml.safe_dump(cfg, _f, default_flow_style=False, sort_keys=False)


rule internal_readme:
    output:
        INTERNALDIR / "README.md",
    benchmark:
        BENCHDIR / "internal_readme.benchmark.txt"
    shell:
        """
        cat <<'EOF' > {output}
# Internal Pipeline Files

This directory contains intermediate files for the LITMUS pipeline.

## Data Flow & Directory Structure

### 1. `qc/` & `fastq/`
- `qc/trimming/`: Trimming reports from `cutseq`.
- `qc/trimmed/`: FastQC reports for trimmed reads.
- `qc/unmapped/`: FastQC reports for unmapped reads.
- `qc/rnaseq/`: coralsnake rnaseqc per-sample metrics + gene/exon count tables.
- `fastq/discarded/`: Reads discarded during trimming (adapter dimers, too-short, or low-quality).
- `fastq/unmapped/`: Reads that failed to map to any reference.

### 2. `ref/`
- Generated indices and processed reference files organized in subdirectories.

### 3. `bam/`
- `bam/per_run/`: Initial alignments for each sequencing run.
- `bam/*.genome.bam`: Direct genome alignments. The combined BAM is in `genome/<sample>.bam`.
- `bam/*.transcript.bam`: Aligned to the transcriptome.

### 4. `stats/`
- `stats/count/`: Read count throughput tables.
- `stats/dedup/`: Detailed logs from `markdup` deduplication.
- `stats/ratio/by_motif/`: Global conversion ratios grouped by 3-mer motifs.
- `stats/mqc/reads/`: Summaries for the Mapping report.
- `stats/mqc/sites/`: Summaries for the Site report.
- `stats/report/`: Metagene / logo / motif-enrichment profiles and the
  rendered HTML sections consumed by `final_report`.

### 5. `pileup/`
- `pileup/per_sample/`: Site-level data (tsv.gz) for each sample.
- `pileup/transcript.parquet`: Merged transcriptome pileup.
- `pileup/genome.parquet`: Merged genomic pileup.

---
*Note: For final results (including merged `sites.tsv.gz`), see `report_reads/` and `report_sites/`.*
EOF
        """


# Prepare a reference FASTA for a layer.  Two cases:
#   * user-supplied FASTA (list) -> combine into internal_files/ref/<key>.fa
#   * GTF-derived (gtf + liftover) -> coralsnake prepare -> <key>.fa + <key>.tsv
# The reference's ``liftover`` target (e.g. genome) supplies the genome FASTA
# used by prepare to extract transcript sequences.
def _ref_is_gtf(key: str) -> bool:
    """True if the reference is GTF-derived (declares a liftover target).

    A reference with ``liftover`` is a feature reference (e.g. mrna) built from
    a GTF; the genome reference has a ``gtf`` for annotation but is NOT
    GTF-derived (no liftover).
    """
    ref = REF.get(key, {})
    return bool(ref.get("liftover"))

# Prepare a reference FASTA for a layer.  Two cases:
#   * GTF-derived (gtf + liftover) -> coralsnake prepare from the target's
#     genome FASTA + the GTF, producing <key>.fa + <key>.tsv.
#   * user-supplied FASTA (list) -> combine into <key>.fa.
def _prepare_ref_inputs(key):
    ref = REF.get(key, {})
    if _ref_is_gtf(key):
        # GTF-derived: genome FASTA comes from the liftover target (e.g. genome).
        target = ref.get("liftover")
        genome_fa = str(INTERNALDIR / f"ref/{target}.fa") if target else None
        return {"fa": genome_fa or [], "gtf": ref["gtf"]}
    fa = ref.get("fa")
    return {"fa": fa or [], "gtf": []}

rule prepare_reference:
    input:
        fa=lambda wildcards: _prepare_ref_inputs(wildcards.key)["fa"],
        gtf=lambda wildcards: _prepare_ref_inputs(wildcards.key)["gtf"],
    output:
        fa=INTERNALDIR / "ref/{key}.fa",
        fai=INTERNALDIR / "ref/{key}.fa.fai",
        # <key>.tsv only for GTF-derived references (used by liftover).
        info=INTERNALDIR / "ref/{key}.tsv",
    threads: 16
    resources:
        mem_mb=64000
    benchmark:
        BENCHDIR / "prepare_reference_{key}.benchmark.txt"
    run:
        import os
        outdir = os.path.dirname(str(output.fa))
        os.makedirs(outdir, exist_ok=True)
        if input.gtf:
            shell(
                "{PATH.coralsnake} prepare -g {input.gtf:q} -f {input.fa:q} "
                "-o {output.info} -s {output.fa} -c -n -x -t -z"
            )
            shell("{PATH.samtools} faidx {output.fa} --fai-idx {output.fai}")
        else:
            shell("cat {input.fa:q} > {output.fa:q}")
            shell("{PATH.samtools} faidx {output.fa} --fai-idx {output.fai}")
            # Non-GTF-derived references have no liftover annotation; write an
            # empty <key>.tsv so downstream consumers can rely on it existing.
            shell(": > {output.info}")
