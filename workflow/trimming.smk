def _trim_budget(w):
    # One copy stream per mate leaves room for parallel reference preparation.
    if str(config.get("trim", True)).lower() == "false":
        return 2 if is_pe(w.sample, w.rn) else 1
    return max(4, min(16, workflow.cores // 2))


rule trim_reads:
    """Trim adapters (cutseq) for SE or PE reads.

    The {libmode} wildcard (SE/PE) selects the read layout: SE trims R1 only;
    PE trims R1 + R2.  Writes trimmed reads to TEMPDIR, discarded reads and
    the trim report directly to internal_files.
    """
    input:
        r1=lambda wildcards: SAMPLE2DATA[wildcards.sample][wildcards.rn].get("R1") or [],
        r2=lambda wildcards: (
            SAMPLE2DATA[wildcards.sample][wildcards.rn].get("R2") or []
            if is_pe(wildcards.sample, wildcards.rn)
            else []
        ),
    output:
        c1=temp(TEMPDIR / "trim/{libmode}/{sample}_{rn}_R1.fq.gz"),
        c2=temp(TEMPDIR / "trim/{libmode}/{sample}_{rn}_R2.fq.gz"),
        s1=INTERNALDIR / "fastq/discarded/{libmode}/{sample}_{rn}_R1.fq.gz",
        s2=INTERNALDIR / "fastq/discarded/{libmode}/{sample}_{rn}_R2.fq.gz",
        report=INTERNALDIR / "qc/trimming/{libmode}/{sample}_{rn}_mqc.tsv",
    params:
        counter=str(Path(workflow.basedir) / "src/read_counts.py"),
        mate=lambda w, input, output: [input.r2, output.c2] if is_pe(w.sample, w.rn) else [],
        minlen=config.get("min_len", 20),
        trim=str(config.get("trim", True)).lower(),
        cut=lambda wildcards: f"-A {SAMPLE2ADAPTER[wildcards.sample]}",
        # PE adds R2 args to cutseq; SE trims R1 only.
        pe=lambda wildcards: is_pe(wildcards.sample, wildcards.rn),
        # Shell prefix for PE-only copy/gzip steps (empty for PE, '#' comment for SE).
        pe_cp=lambda wildcards: "" if is_pe(wildcards.sample, wildcards.rn) else "#",
        # cutseq args: SE trims R1 only; PE trims R1 + R2.
        cutseq_args=lambda wildcards, output, input: (
            f"-o {output.c1} {output.c2} -d {output.s1} {output.s2} "
            f"--json-file {output.report} {input.r1} {input.r2}"
            if is_pe(wildcards.sample, wildcards.rn)
            else f"-o {output.c1} -d {output.s1} "
                 f"--json-file {output.report} {input.r1}"
        ),
    threads: _trim_budget
    benchmark:
        BENCHDIR / "trim_reads_{libmode}_{sample}_{rn}.benchmark.txt"
    shell:
        """
        if [ "{params.trim}" = "false" ]; then
            # trim: false -> passthrough (reads already trimmed/UMI-extracted upstream)
            {PATH.python} {params.counter:q} copy-mates {threads} {output.report:q} {input.r1:q} {output.c1:q} {params.mate:q}
            gzip -n -c /dev/null > {output.s1:q}
            {params.pe_cp} gzip -n -c /dev/null > {output.s2:q}
        else
            # cutseq does not create output directories; make them first.
            mkdir -p $(dirname {output.c1}) $(dirname {output.s1}) $(dirname {output.report})
            {PATH.cutseq} -t {threads} {params.cut} -m {params.minlen} --auto-rc \
                {params.cutseq_args}
        fi
        # SE runs declare c2/s2 outputs but cutseq only writes R1; create empty
        # R2 files so Snakemake sees all declared outputs produced.  For PE the
        # files already exist (touch is a no-op).
        mkdir -p $(dirname {output.c2}) $(dirname {output.s2}) && touch {output.c2} {output.s2}
        """


# 2b. QC of trimmed reads


rule qc_trimmed:
    input:
        lambda wildcards: (
            TEMPDIR
            / f"trim/{get_lib_subdir(wildcards.sample, wildcards.rn)}/{wildcards.sample}_{wildcards.rn}_{wildcards.rd}.fq.gz"
        ),
    output:
        html=INTERNALDIR / "qc/trimmed/{sample}_{rn}_{rd}/fastqc_report.html",
        text=INTERNALDIR / "qc/trimmed/{sample}_{rn}_{rd}/fastqc_data.txt",
        summary=INTERNALDIR / "qc/trimmed/{sample}_{rn}_{rd}/summary.txt",
    params:
        # falco >= 2.0 creates a subdir named after the input basename inside -o,
        # so point -o at the parent dir (falco makes the {sample}_{rn}_{rd} dir).
        lambda wildcards: INTERNALDIR / "qc/trimmed",
    benchmark:
        BENCHDIR / "qc_trimmed_{sample}_{rn}_{rd}.benchmark.txt"
    shell:
        "{PATH.falco} -o {params} {input}"


rule report_qc_trimmed:
    input:
        [
            INTERNALDIR / f"qc/trimmed/{sample}_{rn}_{rd}/fastqc_data.txt"
            for sample, v in SAMPLE2DATA.items()
            for rn, v2 in v.items()
            for rd in v2.keys()
        ],
    output:
        "report_reads/trimmed.html",
    benchmark:
        BENCHDIR / "report_qc_trimmed.benchmark.txt"
    shell:
        "{PATH.report_html} qc {output} {input}"
