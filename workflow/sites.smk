rule spike_ratio:
    input:
        bam=lambda wildcards: (
            expand(INTERNALDIR / "bam/{sample}.genes.bam", sample=SAMPLE2DATA.keys())
            if has_layer("genes")
            else []
        ),
        bai=lambda wildcards: (
            expand(
                INTERNALDIR / "bam/{sample}.genes.bam.bai",
                sample=SAMPLE2DATA.keys(),
            )
            if has_layer("genes")
            else []
        ),
    output:
        tsv=INTERNALDIR / "stats/ratio/probe.tsv",
    threads: 2
    benchmark:
        BENCHDIR / "spike_ratio.benchmark.txt"
    shell:
        """
        {PATH.bam_conv} -t {threads} {input.bam} > {output}
        """


# countmut assigns strand by R1. Reverse libraries expose the complementary
# target on that strand. Counts remain reference-oriented in both cases.
_REVERSE_LIB = str(_mapping_cfg.get("library", "F")).upper() == "R"
_PLUS = -1 if _REVERSE_LIB else 1


def _paired_counts(sample):
    return any(is_pe(sample, run) for run in SAMPLE2DATA[sample])


def _count_expression(w):
    keep = f"([NS] <= {COUNTMUT_MAX_SUB})"
    gate = (
        f"([Yf] >= {COUNTMUT_MIN_CON} and [Zf] <= {COUNTMUT_MAX_UNC}"
        f" and bq >= {COUNTMUT_MIN_BASEQ} and qpos >= {COUNTMUT_TRIM}"
        f" and qlen - qpos > {COUNTMUT_TRIM})"
    )
    if w.view == "all_bases":
        return keep
    # Slot 0 is a vote, not a rejection. Filter *before* overlap resolution.
    if _paired_counts(w.sample):
        return f"{keep} and {gate}"
    return f"{keep} and ({gate} and 1 or 0)"


rule run_countmut:
    """Count one eligible base per fragment. Paired QC uses a separate untrimmed view."""
    input:
        # Site calling runs on the site reftype's BAM: the liftover target
        # (SITE_REF_KEY) on the lifted BAM (transcript reads lifted to genome
        # coords + genome reads); any other site reftype on its own BAM.
        bam=lambda wildcards: _site_bam(wildcards.reftype, wildcards.sample),
        bai=lambda wildcards: _site_bam(wildcards.reftype, wildcards.sample) + ".bai",
        ref=lambda wildcards: REF_BY_LAYER[wildcards.reftype],
    output:
        INTERNALDIR / "pileup/{view,per_sample|all_bases}/{sample}.{reftype}.tsv.gz",
    params:
        router=_count_expression,
        # countmut exposes reference-oriented counts, including on minus rows.
        target=({"A": "T", "C": "G"}[TARGET_BASE] if _REVERSE_LIB else TARGET_BASE),
        orient=str(Path(workflow.basedir) / "src/orient_sites.py"),
        flip_strand=int(_REVERSE_LIB),
        site_filter=(
            f"(strand_code == {_PLUS} and c+t > 0) or (strand_code == {-_PLUS} and g+a > 0)"
            if PILEUP_CT else
            f"(strand_code == {_PLUS} and a+g > 0) or (strand_code == {-_PLUS} and t+c > 0)"
        ),
        fmt_header="chrom\\tpos\\tstrand\\tmotif\\tu0\\tu1\\tm0\\tm1",
        output_fmt=lambda wildcards: "\\t".join(
            ["{chrom}", "{pos+1}", "{strand}", "{motif}"]
            + [
                f"{{strand_code == {_PLUS} and {plus}{group} or {minus}{group}}}"
                for plus, minus in (("cg", "ta") if PILEUP_CT else ("at", "gc"))
                # Boolean filters put kept bases in slot zero. Publish the
                # eligible counts in u1/m1 for the existing merge contract.
                for group in ((1, 0) if wildcards.view == "per_sample" and _paired_counts(wildcards.sample) else (0, 1))
            ]
        ),
    threads: max(4, workflow.cores // 4)
    benchmark:
        BENCHDIR / "run_countmut_{view}_{sample}_{reftype}.benchmark.txt"
    shell:
        """
        set -euo pipefail
        # countmut writes to a file (not stdout); write to a temp file then bgzip.
        tmp=$(mktemp)
        trap 'rm -f "$tmp"' EXIT
        {PATH.countmut} --engine read-walk -i {input.bam} -r {input.ref} -o $tmp -t {threads} \
            -e \"{params.router}\" --target-base {params.target} -p \"{params.site_filter}\" --motif-pad 15 \
            --fmt-header \"{params.fmt_header}\" --output-format \"{params.output_fmt}\"
        if [ {params.flip_strand} = 1 ]; then
            {PATH.python} {params.orient:q} "$tmp" | {PATH.bgzip} -@ {threads} -c > {output}
        else
            {PATH.bgzip} -@ {threads} -c "$tmp" > {output}
        fi
        """


rule motif_rate:
    """Aggregate eligible and all-base counts independently for paired libraries."""
    input:
        pileup=INTERNALDIR / "pileup/per_sample/{sample}.{reftype}.tsv.gz",
        raw=lambda w: (INTERNALDIR / f"pileup/all_bases/{w.sample}.{w.reftype}.tsv.gz"
                       if _paired_counts(w.sample) else []),
    output:
        INTERNALDIR / f"stats/ratio/by_motif/{{sample}}.{{reftype}}.tsv",
    params:
        target_base=TARGET_BASE,
        paired=lambda w: int(_paired_counts(w.sample)),
    benchmark:
        BENCHDIR / "motif_rate_{sample}_{reftype}.benchmark.txt"
    shell:
        "gzip -dc {input.pileup:q} {input.raw:q} | awk -v paired={params.paired} -F '\\t' -v target=\"{params.target_base}\" "
        '\'BEGIN{{OFS="\\t";print "Motif","Count","Unconverted","Depth","Ratio","Count_all","Unconverted_all","Depth_all","Ratio_all"}} '
        "($2 !~ /^[0-9]+$/){{view++;next}} ($5+$6+$7+$8+0)>0{{ "
        "m=toupper(substr($4,15,3)); "
        'if(m ~ "^[ATGC]+$" && substr(m,2,1) == target){{ '
        "if(!paired || view==2){{a=$5+$6;g=$7+$8;d=a+g;na[m]++;ua[m]+=a;da[m]+=d;ra[m]+=a/d}}"
        "if(view==1 && ($6+$8+0)>0){{n1[m]++;u1[m]+=$6;d1[m]+=$6+$8;r1[m]+=$6/($6+$8)}}}}}}"
        "END{{for(m in da) print m,(n1[m]+0),(u1[m]+0),(d1[m]+0),(n1[m]>0?r1[m]/n1[m]:0),na[m],ua[m],da[m],ra[m]/na[m]}}' > {output}"


rule join_pileup:
    input:
        # The {reftype} wildcard comes from the output; expand over samples.
        [INTERNALDIR / f"pileup/per_sample/{sample}.{{reftype}}.tsv.gz"
         for sample in SAMPLE2DATA],
    output:
        INTERNALDIR / f"pileup/{{reftype}}.parquet",
    params:
        samples=" ".join(SAMPLE2DATA.keys()),
        requires=" ".join(
            [("0" if s in SKIP_SAMPLES else "1") for s in SAMPLE2DATA.keys()]
        ),
    threads: max(4, min(16, workflow.cores // 2))
    benchmark:
        BENCHDIR / "join_pileup_{reftype}.benchmark.txt"
    shell:
        """
        OMP_NUM_THREADS={threads} {PATH.merge_samples} --files {input} --names {params.samples} --output {output} --requires {params.requires}
        """


rule merge_sites:
    """Write the final sites table from the site-calling pileups.

    Each site reftype (mutation: true) is site-called on its own BAM; the
    liftover target is site-called on the lifted BAM (transcript reads lifted
    to genome coords + genome reads).  This rule unions every site reftype's
    pileup into the report_sites/sites.tsv.gz table.
    """
    input:
        pileups=expand(
            INTERNALDIR / "pileup/{reftype}.parquet",
            reftype=SITE_REFTYPES,
        ),
    output:
        "report_sites/sites.tsv.gz",
    threads: max(4, min(16, workflow.cores // 2))
    benchmark:
        BENCHDIR / "merge_sites.benchmark.txt"
    resources:
        runtime=720
    shell:
        """
        OMP_NUM_THREADS={threads} {PATH.remap_genome} -b {input.pileups:q} -o {output} --min-depth {config[min_merged_depth]}
        """


import json

SITE_MODELS = config.get("site_models", {})
ADAPTIVE_Q = float(config.get("adaptive_q", 0.01))
if not 0 < ADAPTIVE_Q < 1:
    raise ValueError("adaptive_q must be between zero and one")
if "adaptive_q" in config and PILEUP_CT:
    raise ValueError("adaptive_q is only available for A-based assays")
if SITE_MODELS and PILEUP_CT:
    raise ValueError("site_models are only available for A-based assays")


rule filter_sites:
    """Filter the raw sites table with a GC-background statistical model.

    Fit motif and GC background. Report one-sided beta-binomial probabilities
    and BH-adjusted values per library alongside the candidate screen.
    """
    input:
        "report_sites/sites.tsv.gz",
    output:
        fl="report_sites/filtered.tsv",
        audit="report_sites/filtered.tsv.audit.json",
        model="report_sites/filtered.background.json",
        hits="report_sites/filtered.q05.tsv",
        priority=[] if PILEUP_CT else ["report_sites/filtered.priority.tsv", "report_sites/filtered.adaptive.tsv"],
    params:
        models=json.dumps(SITE_MODELS),
        shortlist="" if PILEUP_CT else f"--priority --adaptive --adaptive-q {ADAPTIVE_Q}",
    threads: max(4, min(16, workflow.cores // 2))
    benchmark:
        BENCHDIR / "filter_sites.benchmark.txt"
    shell:
        """
        POLARS_MAX_THREADS={threads} {PATH.filter_sites} -i {input:q} -o {output.fl:q} --site-models {params.models:q} {params.shortlist}
        """


rule annotate_sites:
    """Annotate the filtered sites table with gene/transcript/region info.

    Runs coralsnake annotate on report_sites/filtered.tsv (columns 1,2,3 =
    Chrom,Pos,Strand) against the genome GTF, appending gene_id,
    transcript_id, transcript_pos, region, gene_pos, etc.  Produces
    report_sites/filtered.annotated.tsv.
    """
    input:
        sites="report_sites/filtered.tsv",
        gtf=REF[SITE_REF_KEY]["gtf"],
    output:
        "report_sites/filtered.annotated.tsv",
    threads: 2
    benchmark:
        BENCHDIR / "annotate_sites.benchmark.txt"
    shell:
        """
        POLARS_MAX_THREADS={threads} {PATH.coralsnake} annotate -i {input.sites} -o {output} \
            --reference-gtf {input.gtf} -c 1,2,3 -H -s
        """


rule group_sites:
    input:
        "report_sites/sites.tsv.gz",
    output:
        "report_sites/grouped/{group}.parquet",
    params:
        names=lambda wildcards: GROUP2SAMPLE[wildcards.group],
    threads: 2
    benchmark:
        BENCHDIR / "group_sites_{group}.benchmark.txt"
    shell:
        """
        POLARS_MAX_THREADS={threads} {PATH.sum_groups} -i {input:q} -o {output:q} -n {params.names:q}
        """
