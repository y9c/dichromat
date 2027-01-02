include: "workflow/common.smk"


rule all:
    input:
        "report.html",
        "report_reads/mapping.html",
        "report_reads/trimmed.html",
        "report_reads/unmapped.html",
        "report_sites/sites.html",
        "report_sites/filtered.tsv",
        [] if PILEUP_CT else ["report_sites/filtered.priority.tsv", "report_sites/filtered.adaptive.tsv"],
        "report_sites/filtered.annotated.tsv",
        expand("report_sites/grouped/{group}.parquet", group=GROUP2SAMPLE.keys()),
        expand(INTERNALDIR / "qc/rnaseq/{sample}.metrics.tsv", sample=SAMPLE2DATA.keys()),
        [
            INTERNALDIR / f"fastq/discarded/{get_lib_subdir(sample, rn)}/{sample}_{rn}_{rd}.fq.gz"
            for sample, v in SAMPLE2DATA.items()
            for rn, v2 in v.items()
            for rd in v2.keys()
        ],
        INTERNALDIR / "README.md",
        INTERNALDIR / "stats/ratio/probe.tsv" if has_layer("genes") else [],
    benchmark:
        BENCHDIR / "all.benchmark.txt"


include: "workflow/references.smk"
include: "workflow/trimming.smk"
include: "workflow/mapping.smk"
include: "workflow/alignments.smk"
include: "workflow/sites.smk"
include: "workflow/reports.smk"
