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
within each position. Sparse libraries with fewer than 100 retained positions
or 1,000 effective observations do not receive adjusted calls.

Use a one-sided beta-binomial tail, with the binomial limit under negligible
dispersion. Depth must exceed ten. Counts below two or at or below expectation
receive P = 1. BH correction includes every depth-eligible position per library.
The candidate table keeps supported sites with nominal P ≤ 0.05 or retained
fraction ≥ 10%. That display threshold does not exclude significant low
fractions. For discoveries use filtered.q05.tsv and check the library-specific
q column in multi-library analyses. The union is not a joint FDR guarantee.

filtered.background.json records fitted rates, local effective support,
library mean and dispersion. The audit records the test family and counts.
The parametric null can be misspecified under widespread retention or
mapping artifacts. Validate against assay-matched controls before interpreting
a retained fraction as absolute modification occupancy.
