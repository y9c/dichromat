rule combine_bams:
    input:
        lambda wildcards: [
            INTERNALDIR / f"bam/per_run/{wildcards.sample}_{r}.{wildcards.reftype}.bam"
            for r in SAMPLE2DATA[wildcards.sample]
        ],
    output:
        bam=temp(TEMPDIR / "combined/{sample}.{reftype}.bam"),
        bai=temp(TEMPDIR / "combined/{sample}.{reftype}.bam.bai"),
    params:
        runs=lambda wildcards, input: len(input),
        extra=lambda wildcards, threads: max(0, threads - 1),
    threads: max(4, min(8, workflow.cores // 2))
    benchmark:
        BENCHDIR / "combine_bams_{sample}_{reftype}.benchmark.txt"
    shell:
        """
        mkdir -p $(dirname {output.bam})
        if [ {params.runs} -eq 1 ]; then
            cp {input:q} {output.bam:q}
            {PATH.samtools} index -@ {params.extra} {output.bam:q} {output.bai:q}
        else
            {PATH.samtools} merge -@ {params.extra} -f --write-index -o {output.bam:q}##idx##{output.bai:q} {input:q}
        fi
        """


rule stat_combined:
    input:
        bam=TEMPDIR / "combined/{sample}.{reftype}.bam",
    output:
        stat=INTERNALDIR / "stats/combined/{sample}.{reftype}.txt",
        n=INTERNALDIR / "stats/combined/{sample}.{reftype}.count",
    params:
        extra=lambda wildcards, threads: max(0, threads - 1),
    threads: max(2, workflow.cores // 4)
    benchmark:
        BENCHDIR / "stat_combined_{sample}_{reftype}.benchmark.txt"
    shell:
        """
        {PATH.samtools} flagstat -@ {params.extra} -O TSV {input} > {output.stat}
        {PATH.samtools} view -@ {params.extra} -c -F 384 {input} > {output.n}
        """


rule drop_duplicates:
    input:
        bam=TEMPDIR / "combined/{sample}.{reftype}.bam",
        bai=TEMPDIR / "combined/{sample}.{reftype}.bam.bai",
    output:
        bam=INTERNALDIR / "bam/{sample}.{reftype}.bam",
        txt=INTERNALDIR / "stats/dedup/{sample}.{reftype}.log",
    threads: 4
    benchmark:
        BENCHDIR / "drop_duplicates_{sample}_{reftype}.benchmark.txt"
    shell:
        (r"""
        # An empty cascade layer needs no worker pool. Include unmapped records.
        n=$({PATH.samtools} idxstats {input.bam:q} | awk '{{ n += $3 + $4 }} END {{ print n+0 }}')
        if [ "$n" = 0 ]; then
            cp {input.bam:q} {output.bam:q}
            printf '%s\n' 'Empty BAM' 'Total reads processed: 0' 'Duplicates removed: 0' \
                'Total Unique Reads: 0' 'Deduplication rate: 0.00%' > {output.txt:q}
        else
            {PATH.markdup} -t {threads} -i {input.bam:q} -o {output.bam:q} --report {output.txt:q}
        fi
        """
         if MARKDUP else "cp {input.bam:q} {output.bam:q} && echo disabled > {output.txt:q}")


rule dedup_index:
    input:
        bam=INTERNALDIR / "bam/{sample}.{reftype}.bam",
    output:
        bai=INTERNALDIR / "bam/{sample}.{reftype}.bam.bai",
    params:
        extra=lambda wildcards, threads: max(0, threads - 1),
    threads: 2
    benchmark:
        BENCHDIR / "dedup_index_{sample}_{reftype}.benchmark.txt"
    shell:
        "{PATH.samtools} index -@ {params.extra} {input}"


rule stat_dedup:
    """Reuse the combined statistics when duplicate removal is a byte-for-byte copy."""
    input:
        bam=INTERNALDIR / "bam/{sample}.{reftype}.bam" if MARKDUP else [],
        stat=[] if MARKDUP else INTERNALDIR / "stats/combined/{sample}.{reftype}.txt",
        n=[] if MARKDUP else INTERNALDIR / "stats/combined/{sample}.{reftype}.count",
    output:
        stat=INTERNALDIR / "stats/dedup/{sample}.{reftype}.txt",
        n=INTERNALDIR / "stats/dedup/{sample}.{reftype}.count",
    params:
        extra=lambda wildcards, threads: max(0, threads - 1),
    threads: 2 if MARKDUP else 1
    benchmark:
        BENCHDIR / "stat_dedup_{sample}_{reftype}.benchmark.txt"
    shell:
        ("""
        {PATH.samtools} flagstat -@ {params.extra} -O TSV {input.bam:q} > {output.stat:q}
        {PATH.samtools} view -@ {params.extra} -c -F 384 {input.bam:q} > {output.n:q}
        """ if MARKDUP else """
        cp {input.stat:q} {output.stat:q}
        cp {input.n:q} {output.n:q}
        """)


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
    params:
        outdir=INTERNALDIR / "qc/rnaseq",
        layout=lambda w: "" if any(is_pe(w.sample, rn) for rn in SAMPLE2DATA[w.sample]) else "--unpaired",
    threads: max(4, min(8, workflow.cores // 2))
    benchmark:
        BENCHDIR / "rnaseq_qc_{sample}.benchmark.txt"
    shell:
        """
        set --
        if [[ "$({PATH.coralsnake} qc --help)" == *--threads* ]]; then
            set -- --threads {threads}
        fi
        {PATH.coralsnake} qc --bam {input.bam:q} --gtf {input.gtf:q} \
            --outdir {params.outdir:q} --sample {wildcards.sample:q} {params.layout} \
            --mapping-quality 20 "$@"
        """


def _project_direct(sample):
    # Only the untouched output of a single paired run is still in query order.
    runs = SAMPLE2DATA[sample]
    return (not MARKDUP and not config.get("resolve_exact_pairs")
            and len(runs) == 1 and is_pe(sample, next(iter(runs))))


def _projection_inputs(w):
    if _project_direct(w.sample):
        run = next(iter(SAMPLE2DATA[w.sample]))
        return [TEMPDIR / f"map/PE/{w.sample}_{run}.{_bam_suffix(k)}.bam"
                for k, _ in _lifted_refs()]
    return [INTERNALDIR / f"bam/{w.sample}.{k}.bam" for k, _ in _lifted_refs()]


rule liftover_bam:
    """Project the transcript layers and sort once in genome space."""
    input:
        target=INTERNALDIR / f"bam/{{sample}}.{SITE_REF_KEY}.bam",
        lifted=_projection_inputs,
        infos=[INTERNALDIR / f"ref/{k}.tsv" for k, _ in _lifted_refs()],
        script=str(Path(workflow.basedir) / "src/project_bam.py"),
        resolver=str(Path(workflow.basedir) / "src/resolve.py"),
    output:
        bam="genome/{sample}.bam",
        bai="genome/{sample}.bam.bai",
    params:
        grouped=lambda w: "--grouped" if _project_direct(w.sample) else "",
        resolve="--resolve" if config.get("resolve_exact_pairs") is True else "",
        paired=lambda w: "--paired" if any(is_pe(w.sample, rn) for rn in SAMPLE2DATA[w.sample]) else "",
        workers=lambda wildcards, threads: max(1, min(threads - 1, max(6, threads - 2 - threads // 4))),
        # Reserve a stream coordinator and sorting capacity on larger jobs.
        # Keep the nominal sort buffer near 256 MiB across thread budgets.
        extra=lambda wildcards, threads: threads // 4 if threads > 8 else min(3, threads - 1),
        sort_memory=lambda wildcards, threads: f"{max(16, 256 // (threads // 4 + 1))}M" if threads > 8 else ("64M" if threads >= 4 else "120M"),
    # Direct projection can start alongside the transcript sort and statistics.
    threads: lambda w: min(16, max(8, workflow.cores // 2) if _project_direct(w.sample) else workflow.cores)
    benchmark:
        BENCHDIR / "liftover_bam_{sample}.benchmark.txt"
    shell:
        """
        set -eo pipefail
        {PATH.python} {input.script:q} --genome {input.target:q} --samtools {PATH.samtools:q} \
            --bams {input.lifted:q} --annotations {input.infos:q} {params.paired} {params.resolve} {params.grouped} --workers {params.workers} | \
            {PATH.samtools} sort -@ {params.extra} -m {params.sort_memory} --write-index -O BAM \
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
    params:
        counter=str(Path(workflow.basedir) / "src/read_counts.py"),
    threads: 1
    benchmark:
        BENCHDIR / "count_reads_{sample}.benchmark.txt"
    shell:
        """
        {PATH.python} {params.counter:q} {input.report:q} > {output:q}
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
