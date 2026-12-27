rule mqc_mapping:
    input:
        counts=expand(
            INTERNALDIR / "stats/count/{sample}.tsv", sample=SAMPLE2DATA.keys()
        ),
        dedup_logs=expand(
            INTERNALDIR / "stats/dedup/{sample}.{reftype}.log",
            sample=SAMPLE2DATA.keys(),
            reftype=REFTYPES,
        ),
        trim_jsons=[
            INTERNALDIR / f"qc/trimming/{get_lib_subdir(s, r)}/{s}_{r}_mqc.tsv"
            for s in SAMPLE2DATA
            for r in SAMPLE2DATA[s]
        ],
    output:
        mapping=INTERNALDIR / "stats/mqc/reads/mapping_stats_mqc.tsv",
        dedup=INTERNALDIR / "stats/mqc/reads/dedup_stats_mqc.tsv",
    benchmark:
        BENCHDIR / "mqc_mapping.benchmark.txt"
    threads: 4
    shell:
        """
        mkdir -p $(dirname {output.mapping})
        {PATH.mqc_mapping} {output.mapping} {output.dedup} {input.counts} --dedup-logs {input.dedup_logs} --trim-jsons {input.trim_jsons}
        """


rule mqc_sites:
    input:
        motifs=expand(
            INTERNALDIR / "stats/ratio/by_motif/{sample}.{reftype}.tsv",
            sample=SAMPLE2DATA.keys(),
            reftype=SITE_REFTYPES,
        ),
        sites_file=[
            INTERNALDIR / f"pileup/{r}.parquet" for r in SITE_REFTYPES
        ],
    output:
        motifs=INTERNALDIR / "stats/mqc/sites/motif_conversion_mqc.tsv",
        site_sum=INTERNALDIR / "stats/mqc/sites/site_summary_mqc.tsv",
        site_dist=INTERNALDIR / "stats/mqc/sites/site_distribution_mqc.tsv",
        site_depth=INTERNALDIR / "stats/mqc/sites/site_depth_mqc.tsv",
        reftype_tables=expand(
            INTERNALDIR / "stats/mqc/sites/motif_ratio_{reftype}_mqc.tsv",
            reftype=SITE_REFTYPES,
        ),
    params:
        target_base=TARGET_BASE,
        reftype_tables=lambda wildcards, output: " ".join(
            f"--reftype-table {r}={output.reftype_tables[i]}"
            for i, r in enumerate(SITE_REFTYPES)
        ),
    benchmark:
        BENCHDIR / "mqc_sites.benchmark.txt"
    threads: 16
    resources:
        runtime=720
    shell:
        """
        mkdir -p $(dirname {output.motifs})
        {PATH.mqc_sites} {output.motifs} {output.site_sum} {output.site_dist} {output.site_depth} {params.reftype_tables} --motif-files {input.motifs} --sites-file {input.sites_file} --target-base {params.target_base}
        """


rule report_mapping:
    input:
        INTERNALDIR / "stats/mqc/reads/mapping_stats_mqc.tsv",
        INTERNALDIR / "stats/mqc/reads/dedup_stats_mqc.tsv",
        # map_cascade produces ONE summary with all layer stats; the old
        # premap/mainmap/remap split is gone.
        [
            INTERNALDIR / f"stats/map/{get_lib_subdir(s, r)}/{s}_{r}.summary"
            for s in SAMPLE2DATA
            for r in SAMPLE2DATA[s]
        ],
    output:
        "report_reads/mapping.html",
    params:
        report_name="mapping.html",
        report_dir=str(Path("report_reads")),
    benchmark:
        BENCHDIR / "report_mapping.benchmark.txt"
    shell:
        "{PATH.report_html} tables {output} {input}"


rule report_sites:
    """Render all site-related report sections into one sites.html.

    Sections: the site table (from mqc stats), metagene coverage + sequence
    logo (from sites.tsv.gz), and per-sample motif conversion + enrichment
    (from the per-motif rate tables).  Each section is rendered to a temp HTML
    then assembled into report_sites/sites.html.
    """
    input:
        # site table stats (from mqc_sites)
        mqc=expand(
            INTERNALDIR / "stats/mqc/sites/{f}",
            f=["motif_conversion_mqc.tsv", "site_summary_mqc.tsv",
               "site_distribution_mqc.tsv", "site_depth_mqc.tsv"],
        ),
        motif_ratio=expand(
            INTERNALDIR / "stats/mqc/sites/motif_ratio_{reftype}_mqc.tsv",
            reftype=SITE_REFTYPES,
        ),
        # site context (metagene + logo)
        sites="report_sites/sites.tsv.gz",
        gtf=REF[SITE_REF_KEY]["gtf"],
        # per-sample motif conversion + enrichment
        by_motif=expand(
            INTERNALDIR / "stats/ratio/by_motif/{sample}.{reftype}.tsv",
            sample=SAMPLE2DATA.keys(),
            reftype=SITE_REFTYPES,
        ),
        by_genome=expand(
            INTERNALDIR / f"stats/ratio/by_motif/{{sample}}.{SITE_REF_KEY}.tsv",
            sample=SAMPLE2DATA.keys(),
        ) if SITE_REF_KEY in SITE_REFTYPES else [],
        filtered="report_sites/filtered.tsv",
    output:
        "report_sites/sites.html",
    threads: 8
    benchmark:
        BENCHDIR / "report_sites.benchmark.txt"
    params:
        samples=list(SAMPLE2DATA),
        genome_args=lambda wildcards, input: ["--by-motif-genome", *input.by_genome] if input.by_genome else [],
        target_base=TARGET_BASE,
        reftypes=SITE_REFTYPES,
    shell:
        """
        export REPORT_HTML="{PATH.report_html}"
        export CORALSNAKE="{PATH.coralsnake}"
        export MOTIF_ENRICH="{PATH.motif_enrich}"
        {PATH.report_sites} {output:q} \
            --mqc {input.mqc:q} \
            --motif-ratio {input.motif_ratio:q} \
            --sites {input.sites:q} --gtf {input.gtf:q} \
            --by-motif {input.by_motif:q} \
            --filtered {input.filtered:q} {params.genome_args:q} --base {params.target_base:q} \
            --samples {params.samples:q} --reftypes {params.reftypes:q}
        """


rule report_rnaseq:
    """Render the coralsnake rnaseq_qc metrics into a per-sample QC table.

    Reads internal_files/qc/rnaseq/{sample}.metrics.tsv (read length, fragment
    sizes, mapping/exonic rates, etc.) and pivots them into one table for the
    final report.
    """
    input:
        expand(
            INTERNALDIR / "qc/rnaseq/{sample}.metrics.tsv",
            sample=SAMPLE2DATA.keys(),
        ),
    output:
        INTERNALDIR / "stats/report/rnaseq.html",
    benchmark:
        BENCHDIR / "report_rnaseq.benchmark.txt"
    shell:
        "{PATH.report_html} rnaseq {output} {input}"


rule final_report:
    """Assemble one self-contained report.html from all per-section HTML."""
    input:
        # All report sections, referenced uniformly via ``rules.<rule>.output``.
        rules.report_qc_trimmed.output,
        rules.unmapped_report.output,
        rules.report_mapping.output,
        rules.report_sites.output,   # site table + metagene + logo + motif + enrich
        rules.report_rnaseq.output,
    output:
        "report.html",
    benchmark:
        BENCHDIR / "final_report.benchmark.txt"
    shell:
        """
        mkdir -p report_reads report_sites
        {PATH.report_html} assemble {output} {input}
        """
