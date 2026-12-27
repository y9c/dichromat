rule combine_bams:
    input:
        lambda wildcards: [
            INTERNALDIR / f"bam/per_run/{wildcards.sample}_{r}.{wildcards.reftype}.bam"
            for r in SAMPLE2DATA[wildcards.sample]
        ],
    output:
        bam=temp(TEMPDIR / "combined/{sample}.{reftype}.bam"),
        bai=temp(TEMPDIR / "combined/{sample}.{reftype}.bam.bai"),
    threads: 64
    benchmark:
        BENCHDIR / "combine_bams_{sample}_{reftype}.benchmark.txt"
    shell:
        """
        mkdir -p $(dirname {output.bam})
        {PATH.samtools} merge -@ {threads} -f --write-index -o {output.bam}##idx##{output.bai} {input}
        """


rule stat_combined:
    input:
        bam=TEMPDIR / "combined/{sample}.{reftype}.bam",
    output:
        stat=INTERNALDIR / "stats/combined/{sample}.{reftype}.txt",
        n=INTERNALDIR / "stats/combined/{sample}.{reftype}.count",
    threads: 4
    benchmark:
        BENCHDIR / "stat_combined_{sample}_{reftype}.benchmark.txt"
    shell:
        """
        {PATH.samtools} flagstat -@ {threads} -O TSV {input} > {output.stat}
        {PATH.samtools} view -@ {threads} -c -F 384 {input} > {output.n}
        """


rule drop_duplicates:
    input:
        bam=TEMPDIR / "combined/{sample}.{reftype}.bam",
        bai=TEMPDIR / "combined/{sample}.{reftype}.bam.bai",
    output:
        bam=INTERNALDIR / "bam/{sample}.{reftype}.bam",
        txt=INTERNALDIR / "stats/dedup/{sample}.{reftype}.log",
    threads: 64
    benchmark:
        BENCHDIR / "drop_duplicates_{sample}_{reftype}.benchmark.txt"
    shell:
        ("{PATH.markdup} -t {threads} -i {input.bam:q} -o {output.bam:q} --report {output.txt:q}"
         if MARKDUP else "cp {input.bam:q} {output.bam:q} && echo disabled > {output.txt:q}")


rule dedup_index:
    input:
        bam=INTERNALDIR / "bam/{sample}.{reftype}.bam",
    output:
        bai=INTERNALDIR / "bam/{sample}.{reftype}.bam.bai",
    threads: 8
    benchmark:
        BENCHDIR / "dedup_index_{sample}_{reftype}.benchmark.txt"
    shell:
        "{PATH.samtools} index -@ {threads} {input}"


rule stat_dedup:
    input:
        bam=INTERNALDIR / "bam/{sample}.{reftype}.bam",
    output:
        stat=INTERNALDIR / "stats/dedup/{sample}.{reftype}.txt",
        n=INTERNALDIR / "stats/dedup/{sample}.{reftype}.count",
    threads: 4
    benchmark:
        BENCHDIR / "stat_dedup_{sample}_{reftype}.benchmark.txt"
    shell:
        """
        {PATH.samtools} flagstat -@ {threads} -O TSV {input} > {output.stat}
        {PATH.samtools} view -@ {threads} -c -F 384 {input} > {output.n}
        """


rule rnaseq_qc:
    """Run coralsnake qc (rnaseqc-style) on the deduplicated genome BAM.

    Produces per-sample RNA-seq QC metrics + gene/exon count tables from the
    genome-aligned BAM + GTF.  The default mapping-quality (255) rejects all
    short-read alignments (MAPQ 16-60), so we lower it to a realistic 20.
    Single-end libraries use --unpaired (no proper-pair requirement).
    """
    input:
        bam="genome/{sample}.bam",
        bai="genome/{sample}.bam.bai",
        gtf=REF[SITE_REF_KEY]["gtf"],
    output:
        metrics=INTERNALDIR / "qc/rnaseq/{sample}.metrics.tsv",
        genes=INTERNALDIR / "qc/rnaseq/{sample}.gene_reads.tsv",
        tpm=INTERNALDIR / "qc/rnaseq/{sample}.gene_tpm.tsv",
        exons=INTERNALDIR / "qc/rnaseq/{sample}.exon_reads.tsv",
    threads: 8
    benchmark:
        BENCHDIR / "rnaseq_qc_{sample}.benchmark.txt"
    run:
        # coralsnake qc writes into --outdir; the declared paths already match.
        outdir = INTERNALDIR / "qc/rnaseq"
        outdir.mkdir(parents=True, exist_ok=True)
        # PE if any run of the sample is paired-end.
        is_pe_sample = any(is_pe(wildcards.sample, rn) for rn in SAMPLE2DATA[wildcards.sample])
        unpaired = "" if is_pe_sample else "--unpaired"
        shell(
            "{PATH.coralsnake} qc --bam {input.bam:q} --gtf {input.gtf:q} "
            "--outdir {outdir:q} --sample {wildcards.sample:q} {unpaired} "
            "--mapping-quality 20"
        )


rule liftover_bam:
    """Project the transcript layers and sort once in genome space."""
    input:
        target=INTERNALDIR / f"bam/{{sample}}.{SITE_REF_KEY}.bam",
        lifted=[INTERNALDIR / f"bam/{{sample}}.{k}.bam" for k, _ in _lifted_refs()],
        infos=[INTERNALDIR / f"ref/{k}.tsv" for k, _ in _lifted_refs()],
        script=str(Path(workflow.basedir) / "src/project_bam.py"),
    output:
        bam="genome/{sample}.bam",
        bai="genome/{sample}.bam.bai",
    params:
        paired=lambda w: "--paired" if any(is_pe(w.sample, rn) for rn in SAMPLE2DATA[w.sample]) else "",
    threads: 8
    benchmark:
        BENCHDIR / "liftover_bam_{sample}.benchmark.txt"
    shell:
        """
        set -eo pipefail
        {PATH.python} {input.script:q} --genome {input.target:q} --samtools {PATH.samtools:q} \
            --bams {input.lifted:q} --annotations {input.infos:q} {params.paired} | \
            {PATH.samtools} sort -@ {threads} -m 768M --write-index -O BAM \
            -o {output.bam:q}##idx##{output.bai:q} -
        """


rule count_reads:
    input:
        report=lambda wildcards: [
            INTERNALDIR / f"qc/trimming/{get_lib_subdir(wildcards.sample, r)}/{wildcards.sample}_{r}_mqc.tsv"
            for r in SAMPLE2DATA[wildcards.sample].keys()
        ],
        count1=(
            INTERNALDIR / "stats/combined/{sample}.contamination.count"
            if has_layer("contamination")
            else []
        ),
        count2=(
            INTERNALDIR / "stats/dedup/{sample}.contamination.count"
            if has_layer("contamination")
            else []
        ),
        count3=(
            INTERNALDIR / "stats/combined/{sample}.genes.count" if has_layer("genes") else []
        ),
        count4=(INTERNALDIR / "stats/dedup/{sample}.genes.count" if has_layer("genes") else []),
        count5=(
            INTERNALDIR / "stats/combined/{sample}.transcript.count"
            if has_layer("transcript")
            else []
        ),
        count6=(
            INTERNALDIR / "stats/dedup/{sample}.transcript.count"
            if has_layer("transcript")
            else []
        ),
        count7=INTERNALDIR / "stats/combined/{sample}.genome.count",
        count8=INTERNALDIR / "stats/dedup/{sample}.genome.count",
    output:
        INTERNALDIR / "stats/count/{sample}.tsv",
    threads: 2
    benchmark:
        BENCHDIR / "count_reads_{sample}.benchmark.txt"
    shell:
        """
        printf "Raw\\t"$(grep -h -P 'input": [0-9]+,' -m 1 {input.report} |awk '{{ gsub(",","",$NF);a+=$NF }}END{{ print a }}')"\\n" > {output}
        printf "Clean\\t"$(grep -h -P 'output": [0-9]+,' -m 1 {input.report} |awk '{{ gsub(",","",$NF);a+=$NF }}END{{ print a }}')"\\n" >> {output}
        if [ -n '{input.count1}' ] && [ -s '{input.count1}' ]; then
            printf "Contamination_Passed\\t"$(cat {input.count1})"\\n" >> {output}
        fi
        if [ -n '{input.count2}' ] && [ -s '{input.count2}' ]; then
            printf "Contamination_Dedup\\t"$(cat {input.count2})"\\n" >> {output}
        fi
        if [ -n '{input.count3}' ] && [ -s '{input.count3}' ]; then
            printf "Masking_Passed\\t"$(cat {input.count3})"\\n" >> {output}
        fi
        if [ -n '{input.count4}' ] && [ -s '{input.count4}' ]; then
            printf "Masking_Dedup\\t"$(cat {input.count4})"\\n" >> {output}
        fi
        if [ -s '{input.count5}' ]; then
            printf "Transcript_Passed\\t"$(cat {input.count5})"\\n" >> {output}
        fi
        if [ -s '{input.count6}' ]; then
            printf "Transcript_Dedup\\t"$(cat {input.count6})"\\n" >> {output}
        fi
        printf "Genome_Passed\\t"$(cat {input.count7})"\\n" >> {output}
        printf "Genome_Dedup\\t"$(cat {input.count8})"\\n" >> {output}
        """
