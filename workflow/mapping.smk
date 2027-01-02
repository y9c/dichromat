rule map_cascade:
    input:
        pipeline=PIPELINE_PATH,
        fq1=lambda wildcards: (
            TEMPDIR / f"trim/{get_lib_subdir(wildcards.sample, wildcards.rn)}/{wildcards.sample}_{wildcards.rn}_R1.fq.gz"
        ),
        fq2=lambda wildcards: (
            TEMPDIR / f"trim/{get_lib_subdir(wildcards.sample, wildcards.rn)}/{wildcards.sample}_{wildcards.rn}_R2.fq.gz"
            if is_pe(wildcards.sample, wildcards.rn)
            else []
        ),
        # Reference FASTA for each active layer (from the mapping block).
        refs=lambda wildcards: [REF_BY_LAYER[k] for k in LAYER_KEYS],
    output:
        contam=temp(TEMPDIR / "map/{libmode}/{sample}_{rn}.contam.bam") if has_layer("contamination") else [],
        genes=temp(TEMPDIR / "map/{libmode}/{sample}_{rn}.genes.bam") if has_layer("genes") else [],
        tx=temp(TEMPDIR / "map/{libmode}/{sample}_{rn}.transcript.bam") if has_layer("transcript") else [],
        genome=temp(TEMPDIR / "map/{libmode}/{sample}_{rn}.genome.bam"),
        unmap=temp(TEMPDIR / "map/{libmode}/{sample}_{rn}.final_unmap.bam"),
        summary=INTERNALDIR / "stats/map/{libmode}/{sample}_{rn}.summary",
    threads: int(_mapping_cfg.get("threads", workflow.cores))
    benchmark:
        BENCHDIR / "map_cascade_{libmode}_{sample}_{rn}.benchmark.txt"
    params:
        lanes=lambda w, threads: 2 if (
            threads == 4 and is_pe(w.sample, w.rn)
            and _pipeline_layers[0].get("scheme") == "MK"
            and _pipeline_layers[-1].get("engine") == "hisat3n"
            and all(l.get("engine") == "bwamem3" for l in _pipeline_layers[:-1])
        ) else 1,
        mismatch_args=MISMATCH_ARGS,
        min_mapping_ratio=MIN_MAPPING_RATIO,
        # Build the -r key=path bindings from the active layers.  The genome
        # hisat-3n index prefix is a directory-style prefix (not a single file)
        # so it is appended after the FASTA; the contamination hisat-3n index
        # is likewise referenced by prefix.
        ref_bindings=lambda wildcards: [
            arg for k in LAYER_KEYS for arg in ("-r", f"{k}={_layer_ref_binding(k)}")
        ],
        out_bindings=lambda wildcards, output: [
            arg for k in LAYER_KEYS for arg in ("-o", f"{k}={getattr(output, _out_attr(k))}")
        ],
        r2=lambda wildcards, input: ["-2", str(input.fq2)] if input.fq2 else [],
    shell:
        """
        set -eo pipefail
        {PATH.prismalign} -p {input.pipeline:q} \
            {params.ref_bindings:q} \
            -1 {input.fq1:q} {params.r2:q} \
            {params.out_bindings:q} \
            -u {output.unmap:q} -R {output.summary:q} \
            -t {threads} --processes {params.lanes} {params.mismatch_args:q} \
            --min-mapping-ratio {params.min_mapping_ratio}
        """


# Map each active layer's BAM to a per-run file in internal_files/bam/per_run/.
# The layer key -> output filename mapping is derived from the mapping block
# (contamination -> contamination, genes -> genes, transcript -> transcript,
# genome -> genome).  prismalign outputs unsorted BAMs, so we sort here.
rule finalize_map_bam:
    input:
        lambda wildcards: (
            TEMPDIR
            / f"map/{get_lib_subdir(wildcards.sample, wildcards.rn)}/{wildcards.sample}_{wildcards.rn}.{_bam_suffix(wildcards.reftype)}.bam"
        ),
    output:
        INTERNALDIR / "bam/per_run/{sample}_{rn}.{reftype}.bam",
    threads: max(4, min(8, workflow.cores // 2))
    params:
        memory=lambda w, threads: f"{384 // threads}M" if threads > 4 else LAYER_SORT_MEMORY,
    priority: 4
    benchmark:
        BENCHDIR / "finalize_map_bam_{sample}_{rn}_{reftype}.benchmark.txt"
    shell:
        "{PATH.samtools} sort -@ {threads} -m {params.memory} -O BAM -o {output:q} {input:q}"


rule finalize_unmapped_fq:
    input:
        lambda wildcards: (
            TEMPDIR
            / f"map/{get_lib_subdir(wildcards.sample, wildcards.rn)}/{wildcards.sample}_{wildcards.rn}.final_unmap.bam"
        ),
    output:
        INTERNALDIR / "fastq/unmapped/{sample}_{rn}_{rd}.fq.gz",
    params:
        # PE: each mate is written by its own job (R1 -> -1, R2 -> -2).  SE
        # reads carry flag 4 (unmapped) but NOT the 0x40/0x80 mate flags, so
        # ``samtools fastq -1``/``-o`` (which only write READ1/READ2) extract
        # nothing; SE reads are classified as READ_OTHER and go to ``-0``.
        # Both read the same unmapped BAM (prismalign -u).
        mate=lambda wildcards: (
            "-0"
            if not is_pe(wildcards.sample, wildcards.rn)
            else ("-1" if wildcards.rd == "R1" else "-2")
        ),
        # PE: the other mate stream is discarded; SE has no other stream.
        other=lambda wildcards: (
            ("-2" if wildcards.rd == "R1" else "-1") + " /dev/null -0 /dev/null"
            if is_pe(wildcards.sample, wildcards.rn) else ""
        ),
    benchmark:
        BENCHDIR / "finalize_unmapped_fq_{sample}_{rn}_{rd}.benchmark.txt"
    shell:
        """
        # prismalign writes the final unmapped reads as an interleaved BAM;
        # split into R1/R2 FASTQ (PE) or a single R1 stream (SE).  For PE the
        # mate flag is -1/-2 and the other mate goes to /dev/null; for SE the
        # mate flag is -0 (READ_OTHER) and there is no other stream.
        {PATH.samtools} fastq -F 0x900 {params.mate} {output} {params.other} -s /dev/null -n {input}
        """


rule qc_unmapped:
    input:
        INTERNALDIR / "fastq/unmapped/{sample}_{rn}_{rd}.fq.gz",
    output:
        html=INTERNALDIR / "qc/unmapped/{sample}_{rn}_{rd}/fastqc_report.html",
        text=INTERNALDIR / "qc/unmapped/{sample}_{rn}_{rd}/fastqc_data.txt",
        summary=INTERNALDIR / "qc/unmapped/{sample}_{rn}_{rd}/summary.txt",
    params:
        # falco >= 2.0 creates a subdir named after the input basename inside -o,
        # so point -o at the parent dir (falco makes the {sample}_{rn}_{rd} dir).
        lambda wildcards: INTERNALDIR / "qc/unmapped",
    benchmark:
        BENCHDIR / "qc_unmapped_{sample}_{rn}_{rd}.benchmark.txt"
    shell:
        """
        tmp=$(mktemp -d)
        trap 'rm -rf "$tmp"' EXIT
        fq="$tmp/$(basename {input:q} .gz)"
        gzip -dc {input:q} > "$fq"
        if [ -s "$fq" ]; then
            {PATH.falco} -o {params:q} "$fq"
        else
            mkdir -p "$(dirname {output.html:q})"
            touch {output:q}
        fi
        """


rule unmapped_report:
    input:
        [
            INTERNALDIR / f"qc/unmapped/{s}_{r}_{i}/fastqc_data.txt"
            for s, v in SAMPLE2DATA.items()
            for r, v2 in v.items()
            for i in ["R1", "R2"]
            if i in v2 or (i == "R2" and len(v2) == 2)
        ],
    output:
        "report_reads/unmapped.html",
    benchmark:
        BENCHDIR / "unmapped_report.benchmark.txt"
    shell:
        "{PATH.report_html} qc {output} {input}"
