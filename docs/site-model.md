# Retained-base model

For each library, the input is the retained count and informative depth at each
position. The model assumes most positions are unmodified. It does not read a
truth panel or use a fixed conversion efficiency.

Each site contributes at most 200 observations to the fit. An upper-tail screen
(P < 0.0001) removes likely signal from estimation only. Up to eight updates
estimate the library mean, trinucleotide means and local GC means using a
Gaussian kernel with a five-percentage-point bandwidth. Each local estimate
borrows prior depth equivalent to 25 expected retained observations from
its parent. A factorial moment estimate accounts for residual correlation
within each position. Sparse libraries with fewer than 100 covered positions
or 1,000 effective observations do not receive adjusted calls.

Use a one-sided beta-binomial tail, with the binomial limit under negligible
dispersion. Depth must exceed ten. Counts below two or at or below expectation
receive P = 1. BH correction includes every depth-eligible position per library.
The candidate table keeps supported sites with nominal P ≤ 0.05 or retained
fraction ≥ 10%. That display threshold does not exclude significant low
fractions. For discoveries use filtered.q05.tsv and check the library-specific
q column in multi-library analyses. The union is not a joint FDR guarantee.

For A-based workflows, `filtered.priority.tsv` is an additional shortlist for
experimental validation. Each `Priority_<library>` flag requires q < 0.005,
depth ≥ 15, at least five retained observations and at least 10% retention
in that same library. A row needs one qualifying library. Controls cannot
qualify. This fixed rule retains the original q values and favors stronger
signals. It can miss low-occupancy sites. Use the complete q ≤ 0.05 table
for discovery. The shortlist has no separate empirical precision guarantee.

For high-confidence A-based calls, use `filtered.adaptive.tsv`
(standalone flag `--adaptive`). This table
contains rows with a library-specific `WeightedQ` ≤ 0.01 by default.
Set the top-level YAML key `adaptive_q` or pass `--adaptive --adaptive-q 0.015`
to the standalone filter to reproduce the exploratory benchmark threshold.
The audit records the threshold. This setting leaves discovery calls unchanged. This set may
recover sites outside the unweighted discoveries. Check the per-library
columns before attributing a call to a sample.

The score uses the same depth, background and dispersion model as discovery.
Five folds cycle over 100 kb blocks by one-based position. For each held-out
fold, the other four estimate the frequency of P ≤ 10⁻⁶ among all eligible
positions per trinucleotide, with two prior events at the pooled rate.
Weights average one across eligible sites within each held-out fold. BH
uses P divided by weight and the full library family. Screened positions
remain at P = 1. Background fitting still uses the whole library and
neighboring sites can be dependent. The threshold is a selection rule
without a guarantee of 99% precision.

filtered.background.json records fitted rates, local effective support,
library mean and dispersion. The audit records the test family and counts.
The parametric null can be misspecified under widespread retention or
mapping artifacts. Validate against assay-matched controls before interpreting
a retained fraction as absolute modification occupancy.

## Library-specific analysis

Set `site_models` for A-based assays using names from the merged count table.
Unlisted targets retain the generic fit. An IVT library must occur in the
same count table and cannot also be a target.

```yaml
site_models:
  chemical: cam
  nitrite: glori
  enzymatic: {assay: etam, ivt: control}
  enzymatic_unpaired: etam
```

These profiles are opt-in. CAM raises the background floor where neighboring
loci in the same 250 kb block show excess retention. It caps each neighbor
at 10% retention and 200 observations, excludes both strands at the focal
coordinate and subtracts two estimated standard errors after shrinkage.
GLORI uses the higher of the local and motif-only estimates. Unpaired eTAM
uses the higher of the full fit and a fit excluding one of five groups of
250 kb blocks. These safeguards cannot rescue weak sites by lowering the null.

With a matched eTAM control, the test instead compares retained fractions
at each coordinate. Both depths must exceed ten. At least 100 jointly
covered sites are required. The one-sided Fisher test and a one-sided
normal tail on differences of variance-stabilized angles must both pass.
The angle is 2 asin sqrt((retained + 3/8) / (depth + 3/4)). Estimate the
nonnegative shift by the median difference truncated at zero. Estimate
spread from the centered 90th percentile divided by 1.28155, on both the
absolute and sampling-error-standardized scales. Use the larger spread,
with standardized spread at least one and at least the pooled estimate.
Stratify by motif, flanking GC (0–8, 9–11, 12–20) and inverse sampling
variance (breaks at 25, 100 and 400). Groups below 200 sites use pooled
estimates. BH includes all depth-eligible target positions. Missing control
support contributes no discovery. Controls are omitted from the call table.

This empirical calibration assumes most loci are null. Validate on independent
negative controls before using nominal q values as evidence of FDR control.
The reported retained fraction remains an observed fraction. The generic
background in the diagnostics does not replace the paired test.
