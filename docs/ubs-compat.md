# Replay m5c-ubsseq site detection

Run this adapter on archived counts from [m5c-ubsseq](https://github.com/y9c/m5c-ubsseq/tree/9f5e719edba39ac0ae0b74ec126ec7f8fe6de2bf). It needs the original sample configuration and all four count views in each Arrow IPC file. Raw reads and native LITMUS counts cannot substitute for these inputs.

```sh
python src/ubs_compat.py config.yaml workspace/internal_files/count_sites replay/detected_sites
```

Each sample requires SAMPLE.genes.arrow and SAMPLE.genome.arrow. Use `--refs genome` to analyze just the genome. The destination must be new. Keep the original workspace read-only.

Treated samples contribute to replicate-group masks. Untreated samples receive per-sample tests but cannot add candidates. The union of masks excludes candidates from each sample's background, computed as the unweighted mean retention across remaining positive-depth sites. The one-sided binomial tail and pass criteria follow the original scripts. Results in prefilter, filtered and background are sorted by genomic key where applicable. An empty mask produces a header-only results table. An undefined background stops the replay.

This comparison isolates site selection. It does not validate trimming, mapping, UMI deduplication or fragment overlap in a FASTQ-to-sites comparison.
