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
    threads: 8
    benchmark:
        BENCHDIR / "spike_ratio.benchmark.txt"
    shell:
        """
        {PATH.bam_conv} {input.bam} > {output}
        """


# countmut assigns strand by R1. Reverse libraries expose the complementary
# target on that strand. Counts remain reference-oriented in both cases.
_REVERSE_LIB = str(_mapping_cfg.get("library", "F")).upper() == "R"
_PLUS = -1 if _REVERSE_LIB else 1


rule run_countmut:
    """countmut >= 0.2.2: native per-strand 2-group conversion view
    (chrom pos strand motif u0 u1 m0 m1), written straight by countmut --
    the pileup_reformat.py bridge is gone.

    u0/u1 = reference-base counts (default A; C when pileup_ct), m0/m1 =
    mutation-base counts (default G; T when pileup_ct).  The single -e
    expression is a group router re-expressing the legacy 0.0.8 read gate
    (the pipeline's historical defaults: NS<=1, Yf>=1, Zf<=3, baseq>=20,
    2bp/2bp read-end trim; mapq>=0 is a no-op):

      group 1 = bases passing the high-conversion gate,
      group 0 = all other kept bases (low quality / read-end positions),
      NS > max_sub drops the read entirely (nil) -- exactly as 0.0.8
      discarded failing reads.

    Group 1 (u1/m1) is byte-for-byte the legacy gated count set, so the
    downstream consumers (unfilter_genes_stat / motif_rate /
    merge_samples) keep computing on u1/m1 only; u0/m0 are extra columns in
    the TSV.  NOTE: the 0.0.8 conversion gate reads the Yf/Zf
    (forward-channel) tags even for the C->T view -- kept here for parity.
    The 31-mer motif (pad 15) must stay in sync with substr($4,15,3) in
    motif_rate.
    """
    input:
        # Site calling runs on the site reftype's BAM: the liftover target
        # (SITE_REF_KEY) on the lifted BAM (transcript reads lifted to genome
        # coords + genome reads); any other site reftype on its own BAM.
        bam=lambda wildcards: _site_bam(wildcards.reftype, wildcards.sample),
        bai=lambda wildcards: _site_bam(wildcards.reftype, wildcards.sample) + ".bai",
        ref=lambda wildcards: REF_BY_LAYER[wildcards.reftype],
    output:
        INTERNALDIR / f"pileup/per_sample/{{sample}}.{{reftype}}.tsv.gz",
    params:
        # 2-group router (countmut >= 0.2.2): group 1 = high-conversion bases
        # (legacy 0.0.8 gate), group 0 = all other kept bases; NS > max_sub
        # drops the read (nil).  With equal trims the legacy per-strand
        # condition reduces to `qpos >= trim and qlen - qpos > trim`.
        router=lambda wildcards: (
            "([NS] <= {}) and (([Yf] >= {} and [Zf] <= {} and bq >= {}"
            " and qpos >= {} and qlen - qpos > {}) and 1 or 0)"
        ).format(
            COUNTMUT_MAX_SUB,
            COUNTMUT_MIN_CON,
            COUNTMUT_MAX_UNC,
            COUNTMUT_MIN_BASEQ,
            COUNTMUT_TRIM,
            COUNTMUT_TRIM,
        ),
        # countmut 0.3.4 exposes reference-oriented counts, including on minus rows.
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
                for group in (0, 1)
            ]
        ),
    threads: 64
    benchmark:
        BENCHDIR / "run_countmut_{sample}_{reftype}.benchmark.txt"
    shell:
        """
        set -euo pipefail
        # countmut writes to a file (not stdout); write to a temp file then bgzip.
        tmp=$(mktemp)
        trap 'rm -f "$tmp"' EXIT
        {PATH.countmut} -i {input.bam} -r {input.ref} -o $tmp -t {threads} \
            -e \"{params.router}\" --target-base {params.target} -p \"{params.site_filter}\" --motif-pad 15 \
            --fmt-header \"{params.fmt_header}\" --output-format \"{params.output_fmt}\"
        if [ {params.flip_strand} = 1 ]; then
            {PATH.python} {params.orient:q} "$tmp" | {PATH.bgzip} -@ {threads} -c > {output}
        else
            {PATH.bgzip} -@ {threads} -c "$tmp" > {output}
        fi
        """


rule motif_rate:
    """Per-3-mer conversion rate around target-base sites from the 8-column
    pileup (chrom pos strand motif u0 u1 m0 m1; motif 31-mer, center = 16th
    base, so the 3-mer is substr($4,15,3)).  The first five columns keep the
    legacy schema AND values (group 1 = the legacy gated set):
    Motif/Count/Unconverted/Depth/Ratio.  The three *_all columns additionally
    report the same per-motif stats over ALL kept groups (u0+u1 unconverted,
    u0+u1+m0+m1 depth)."""
    input:
        pileup=INTERNALDIR / f"pileup/per_sample/{{sample}}.{{reftype}}.tsv.gz",
    output:
        INTERNALDIR / f"stats/ratio/by_motif/{{sample}}.{{reftype}}.tsv",
    params:
        target_base=TARGET_BASE,
    benchmark:
        BENCHDIR / "motif_rate_{sample}_{reftype}.benchmark.txt"
    shell:
        "gzip -dc {input.pileup:q} | awk -F '\\t' -v target=\"{params.target_base}\" "
        '\'BEGIN{{OFS="\\t";print "Motif","Count","Unconverted","Depth","Ratio","Count_all","Unconverted_all","Depth_all","Ratio_all"}} '
        "NR>1 && ($5+$6+$7+$8+0)>0{{ "
        "m=toupper(substr($4,15,3)); "
        'if(m ~ "^[ATGC]+$" && substr(m,2,1) == target){{ '
        "a=$5+$6;g=$7+$8;d=a+g;na[m]++;ua[m]+=a;da[m]+=d;ra[m]+=a/d;"
        "if(($6+$8+0)>0){{n1[m]++;u1[m]+=$6;d1[m]+=$6+$8;r1[m]+=$6/($6+$8)}}}}}}"
        "END{{for(m in da) print m,(n1[m]+0),(u1[m]+0),(d1[m]+0),(n1[m]>0?r1[m]/n1[m]:0),na[m],ua[m],da[m],ra[m]/na[m]}}' > {output}"


rule join_pileup:
    input:
        # The {reftype} wildcard comes from the output; expand over samples.
        expand(
            INTERNALDIR / f"pileup/per_sample/{{sample}}.{{reftype}}.tsv.gz",
            sample=SAMPLE2DATA.keys(),
            reftype=SITE_REFTYPES,
        ),
    output:
        INTERNALDIR / f"pileup/{{reftype}}.parquet",
    params:
        samples=" ".join(SAMPLE2DATA.keys()),
        requires=" ".join(
            [("0" if s in SKIP_SAMPLES else "1") for s in SAMPLE2DATA.keys()]
        ),
    threads: lambda wildcards, input: min(int(len(input) * 4), 32)
    benchmark:
        BENCHDIR / "join_pileup_{reftype}.benchmark.txt"
    shell:
        """
        {PATH.merge_samples} --files {input} --names {params.samples} --output {output} --requires {params.requires}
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
    threads: 32
    benchmark:
        BENCHDIR / "merge_sites.benchmark.txt"
    resources:
        runtime=720
    shell:
        """
        {PATH.remap_genome} -b {input.pileups:q} -o {output} --min-depth {config[min_merged_depth]}
        """


rule filter_sites:
    """Filter the raw sites table with a GC-background statistical model.

    Runs for every pipeline (not just eTAM): fits the per-motif m6A level vs
    GC background, computes a chi-square p-value per site, and keeps sites
    above background (p < 1, a candidate screen only).  This is a general m6A site filter
    (the historical eTAM filter, made the default).
    """
    input:
        "report_sites/sites.tsv.gz",
    output:
        fl="report_sites/filtered.tsv",
        audit="report_sites/filtered.tsv.audit.json",
    threads: 64
    benchmark:
        BENCHDIR / "filter_sites.benchmark.txt"
    shell:
        """
        {PATH.filter_sites} -i {input} -o {output.fl}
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
    threads: 8
    benchmark:
        BENCHDIR / "annotate_sites.benchmark.txt"
    shell:
        """
        {PATH.coralsnake} annotate -i {input.sites} -o {output} \
            --reference-gtf {input.gtf} -c 1,2,3 -H -s
        """


rule group_sites:
    input:
        "report_sites/sites.tsv.gz",
    output:
        "report_sites/grouped/{group}.parquet",
    params:
        names=lambda wildcards: GROUP2SAMPLE[wildcards.group],
    threads: 8
    benchmark:
        BENCHDIR / "group_sites_{group}.benchmark.txt"
    shell:
        """
        {PATH.sum_groups} -i {input} -o {output} -n {params.names}
        """
