from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace
import os
import yaml


# Config loading & merging

# Start from the packaged defaults, then layer the user config on top.
with open(Path(workflow.basedir) / "default.yaml") as f:
    merged_config = yaml.safe_load(f)

# `path` and `reference` are deep-merged (dict.update); everything else is a
# plain top-level override.
user_config = dict(config)

for k, v in user_config.items():
    if k == "path" and isinstance(v, dict):
        merged_config["path"].update(v)
    elif k == "reference" and isinstance(v, dict):
        merged_config.setdefault("reference", {}).update(v)
    else:
        merged_config[k] = v

config = merged_config

# samtools sort budgets memory per thread. Four workers share about 768 MiB
# of record buffers, plus merge, compression and runtime overhead.
SORT_MEMORY = "192M"

# Batch / sample metadata

BATCH = config.get("batch", "litmus_run")
SKIP_SAMPLES = config.get("skip_samples", [])


# Container handling

# Detect whether we are already running inside the litmus container.
INSIDE_CONTAINER = os.environ.get("PIPELINE_HOME") == "/pipeline"

# Resolve a relative container path against the Snakefile directory.
CONTAINER = config.get("container")
if CONTAINER and not os.path.isabs(CONTAINER):
    CONTAINER = os.path.normpath(os.path.join(workflow.basedir, CONTAINER))

# Container directive for every rule.  If already inside the container we MUST
# set this to None to avoid nesting.
container: None if INSIDE_CONTAINER else CONTAINER


def resolve_config_path(p):
    """Resolve a (possibly relative / ~-expanded) path to an absolute path."""
    if not p or not isinstance(p, str) or os.path.isabs(p):
        return p
    p = os.path.expanduser(p)
    # 1. Relative to CWD (user workspace or where the command was run).
    if os.path.exists(p):
        return os.path.abspath(p)
    # 2. Relative to the project root (from litmus or the Snakefile dir).
    base = config.get("project_dir", workflow.basedir)
    p_joined = os.path.join(base, p)
    if os.path.exists(p_joined):
        return os.path.normpath(p_joined)
    # 3. Fallback to abspath from CWD.
    return os.path.abspath(p)


# Global path constants & flags

# References.  Two accepted forms:
#   * list of {key, fa/gtf, ...}  (preferred, prismalign key: style)
#   * dict keyed by layer name       (legacy, e.g. {genome: {fa: ...}})
# Both are normalised into REF: {key: {fa, gtf, hisat3n, liftover, ...}}.
_raw_ref = config.get("reference", {})
REF = {}
if isinstance(_raw_ref, list):
    for entry in _raw_ref:
        if not isinstance(entry, dict) or "key" not in entry:
            raise SystemExit("each 'reference' entry needs a 'key'")
        k = str(entry["key"])
        if k in REF:
            raise ValueError(f"Duplicate reference key: {k}")
        REF[k] = {kk: vv for kk, vv in entry.items() if kk != "key"}
else:
    # Legacy dict form: {genome: {fa: ...}, contamination: [...]}
    for k, v in _raw_ref.items():
        REF[str(k)] = v if isinstance(v, dict) else {"fa": v}

# Expand user paths and resolve relative paths in every reference value.
# Path-valued reference fields that get ~/relative expansion.  Non-path
# fields (e.g. ``liftover: genome``) must be left untouched.
_REF_PATH_FIELDS = {"fa", "gtf", "hisat3n", "bwamem3", "index"}


def _resolve_ref_value(v):
    if isinstance(v, dict):
        return {
            kk: (
                [resolve_config_path(x) for x in vv]
                if kk in _REF_PATH_FIELDS and isinstance(vv, list)
                else (resolve_config_path(vv) if kk in _REF_PATH_FIELDS else vv)
            )
            for kk, vv in v.items()
        }
    if isinstance(v, list):
        return [resolve_config_path(x) for x in v]
    return resolve_config_path(v)

for k in REF:
    REF[k] = _resolve_ref_value(REF[k])

TEMPDIR = Path(config.get("tempdir", ".tmp"))
# `path` dict -> SimpleNamespace for dot access (PATH.python, PATH.samtools...).
PATH = SimpleNamespace(**config.get("path", {}))

INTERNALDIR = Path("internal_files")
BENCHDIR = Path(".snakemake/benchmarks")
MARKDUP = config.get("markdup", True)


wildcard_constraints:
    sample=r"[^/\.]+",
    rn=r"run[0-9]+",
    reftype="genome|transcript|genes|contamination",
    libmode="PE|SE",


# Sample parsing (supports both `samples` and `samples_<BATCH>`)

SAMPLE2DATA = defaultdict(lambda: defaultdict(dict))
GROUP2SAMPLE = defaultdict(list)
SAMPLE2ADAPTER = defaultdict(str)

samples_dict = config.get("samples") or config.get(f"samples_{BATCH}")
if not samples_dict:
    raise SystemExit(f"Please add 'samples' or 'samples_{BATCH}' in your config file")

for s, v in samples_dict.items():
    s = str(s)
    # Unified adapter scheme: a built-in cutseq name (TAKARAV2, ECLIP10, ...)
    # or a custom grammar string, passed to cutseq via -A/--adapter-scheme.
    SAMPLE2ADAPTER[s] = v.get("adapter", config.get("adapter", ""))
    if "group" in v:
        GROUP2SAMPLE[v["group"]].append(s)
    if not isinstance(v.get("data"), list) or not v["data"]:
        raise ValueError(f"Sample {s} needs at least one input run")
    for i, v2 in enumerate(v["data"], 1):
        if not isinstance(v2, dict) or set(v2) not in ({"R1"}, {"R1", "R2"}) or not all(v2.values()):
            raise ValueError(f"Sample {s} run {i} requires R1 and optionally R2")
        r = f"run{i}"
        SAMPLE2DATA[str(s)][r] = {
            k: os.path.expanduser(v3) for k, v3 in dict(v2).items()
        }

# The prismalign pipeline YAML is the single source of truth for which mapping
# layers run (and their order).  Parse it here so the Snakefile's reftypes,
# reference binding and downstream rules all follow the declared layers
# instead of hard-coding a transcript+genome cascade.  A genome-only run (e.g.
# bacteria with no spliced transcriptome) uses a pipeline YAML with just the
# ``genome`` layer and the pipeline automatically skips the transcript layer
# (reference build, index, mapping, liftover, merge).
# The prismalign mapping layers are declared inline in the config (``mapping:``
# block), so there is no separate pipeline YAML to maintain.  The Snakefile
# derives the active reftypes here and generates the prismalign pipeline YAML
# that the map_cascade rule consumes (see rule prepare_mapping).
_mapping_cfg = config.get("mapping", {})
if not isinstance(_mapping_cfg, dict) or not _mapping_cfg.get("layers"):
    raise SystemExit("config 'mapping' block missing or has no 'layers'")
_pipeline_layers = _mapping_cfg["layers"]
if not isinstance(_pipeline_layers, list) or any(
    not isinstance(layer, dict) or not layer.get("key") for layer in _pipeline_layers
):
    raise ValueError("Each mapping layer needs a key")
# The generated prismalign pipeline YAML path (written by prepare_mapping
# into the run/workspace directory, so each run gets its own copy).
PIPELINE_PATH = "mapping.generated.yaml"
LAYER_KEYS = [str(layer["key"]) for layer in _pipeline_layers]
if len(set(LAYER_KEYS)) != len(LAYER_KEYS):
    raise ValueError("Duplicate mapping layer key")

# The assay target is independent of the first mapping layer (often a mask).
PILEUP_CT = config.get("pileup_ct", False)
if not isinstance(PILEUP_CT, bool):
    raise ValueError("pileup_ct must be true or false")
TARGET_BASE = "C" if PILEUP_CT else "A"

# Single-channel PrismAlign defaults to Y1/Z1. Keep the downstream gate
# consistent with the two-channel workflow, including lifted alignments.
for layer in _pipeline_layers:
    classes = layer.get("mutation_classes")
    if not classes and layer.get("scheme") in ("BS", "A2G"):
        src, dst = ("C", "T") if layer["scheme"] == "BS" else ("A", "G")
        classes = [dict(name=f"{src}_to_{dst}", source=src, target=dst)]
    if classes and len(classes) == 1:
        item = classes[0]
        if not isinstance(item, dict):
            item = dict(source=item[0], target=item[1],
                        conv_tag=item[2] if len(item) > 2 else None,
                        match_tag=item[3] if len(item) > 3 else None)
        if item.get("conv_tag") not in (None, "Yf") or item.get("match_tag") not in (None, "Zf"):
            raise ValueError(f"{layer['key']}: LITMUS single conversion requires Yf/Zf")
        layer["mutation_classes"] = [dict(item, conv_tag="Yf", match_tag="Zf")]

MIN_MAPPING_RATIO = config.get("min_mapping_ratio", 0.8)
# The container passes default.yaml to Snakemake before the run config.
MAX_MISMATCHES = config.get("max_mismatches")
MAX_MISMATCH_RATIO = config.get("max_mismatch_ratio")
if MAX_MISMATCH_RATIO is None:
    MAX_MISMATCH_RATIO = _mapping_cfg.get("max_mismatch_ratio")

MISMATCH_ARGS = []
if MAX_MISMATCHES is not None:
    if type(MAX_MISMATCHES) is not int or MAX_MISMATCHES < 0:
        raise ValueError("max_mismatches must be a nonnegative integer")
    MISMATCH_ARGS.extend(["-m", str(MAX_MISMATCHES)])
if MAX_MISMATCH_RATIO is not None:
    if type(MAX_MISMATCH_RATIO) not in (int, float) or not 0 <= MAX_MISMATCH_RATIO <= 1:
        raise ValueError("max_mismatch_ratio must be a fraction in [0, 1]")
    MISMATCH_ARGS.extend(["--max-mismatch-ratio", str(MAX_MISMATCH_RATIO)])

# countmut read-gate parameters (the -e group router).  Consolidated into a
# single ``countmut:`` block; defaults mirror the legacy 0.0.8 gate.
COUNTMUT = config.get("countmut", {})
COUNTMUT_MAX_SUB = COUNTMUT.get("max_sub", 1)
COUNTMUT_MIN_CON = COUNTMUT.get("min_con", 1)
COUNTMUT_MAX_UNC = COUNTMUT.get("max_unc", 3)
COUNTMUT_MIN_BASEQ = COUNTMUT.get("min_baseq", 20)
COUNTMUT_TRIM = COUNTMUT.get("trim", 2)
# Active mapping layers (single source of truth from the mapping block).  Use
# ``has_layer(key)`` / the ``ACTIVE_LAYERS`` set instead of the old scattered
# HAS_TRANSCRIPT / HAS_GENES / HAS_CONTAM booleans.
ACTIVE_LAYERS = set(LAYER_KEYS)

def has_layer(key: str) -> bool:
    return key in ACTIVE_LAYERS
# Whether a reference is site-called (mutation calling).  Default: a
# reference with ``liftover`` is NOT site-called separately (its reads are
# lifted into the target's BAM and site-called there); a reference without
# ``liftover`` IS site-called.  An explicit ``mutation: true/false`` overrides.
def _ref_mutation(key: str) -> bool:
    ref = REF.get(key, {})
    if "mutation" in ref:
        return bool(ref["mutation"])
    return not bool(ref.get("liftover"))


# The reference whose BAM receives the lifted reads (the ``liftover`` target
# of any GTF-derived feature reference); it is the genome-coordinate site
# calling target.  Fall back to the conventional ``genome`` key.
_liftover_targets = {
    str(r.get("liftover"))
    for r in REF.values()
    if r.get("liftover")
}
if len(_liftover_targets) > 1:
    raise ValueError("All lifted references must share one genome coordinate system")
SITE_REF_KEY = next(iter(_liftover_targets), "genome")
HAS_GENOME = SITE_REF_KEY in LAYER_KEYS
# The site reference layer's engine decides how its reference is bound: a
# spliced hisat3n layer uses a prebuilt ``.3n`` index prefix, while a plain
# bwamem3 layer (e.g. genome-only bacteria) is bound by FASTA only.
_SITE_REF_LAYER = next((l for l in _pipeline_layers if l.get("key") == SITE_REF_KEY), {})
GENOME_ENGINE = str(_SITE_REF_LAYER.get("engine", ""))
GENOME_HAS_HISAT3N = "hisat3n" in GENOME_ENGINE

# Active reftypes in pipeline-layer order (contamination/genes are the
# optional pre/main masks; transcript+genome the main mapping layers).
REFTYPES = LAYER_KEYS

# Site-calling reftypes: every reference whose ``mutation`` flag is true
# (default: no liftover -> true; has liftover -> false).  Each is site-called
# on its own BAM (the liftover target on the lifted BAM).
SITE_REFTYPES = [k for k in LAYER_KEYS if _ref_mutation(k)]

# Map each layer key to its reference FASTA path.  The reference for a layer is
# the prepared file in internal_files/ref/ (for user FASTA or GTF-derived
# references) or the external genome FASTA.  This is the single source for
# ``-r key=path`` bindings and for run_countmut's per-reftype reference
# resolution.
def _layer_ref_fa(key: str) -> str:
    ref = REF.get(key)
    if ref is None:
        raise KeyError(f"no reference for layer key {key!r}")
    # A GTF-derived reference is prepared into internal_files/ref/<key>.fa.
    if ref.get("gtf") or ref.get("liftover"):
        return str(INTERNALDIR / f"ref/{key}.fa")
    # User-supplied FASTA (single path or list -> combined into <key>.fa).
    fa = ref.get("fa")
    if isinstance(fa, list):
        return str(INTERNALDIR / f"ref/{key}.fa")
    if fa:
        return fa
    raise KeyError(f"reference {key!r} has no fa or gtf")

REF_BY_LAYER = {k: _layer_ref_fa(k) for k in LAYER_KEYS}

# Map a layer key to the map_cascade output attribute holding its BAM.
_OUT_ATTR = {"contamination": "contam", "genes": "genes", "transcript": "tx", "genome": "genome"}
def _out_attr(key: str) -> str:
    return _OUT_ATTR[key]

# Map a reftype (layer key) to the BAM filename suffix prismalign emits for
# that layer (used by finalize_map_bam to find the per-layer BAM in TEMPDIR).
_BAM_SUFFIX = {"contamination": "contam", "genes": "genes", "transcript": "transcript", "genome": "genome"}
def _bam_suffix(key: str) -> str:
    return _BAM_SUFFIX[key]


def _site_bam(reftype: str, sample: str) -> str:
    """The BAM to call sites on for a site reftype.

    The liftover target (SITE_REF_KEY) is site-called on the lifted BAM
    (feature reads lifted to its coords + its own reads).  Any other site
    reftype is site-called on its own deduplicated BAM.
    """
    if reftype == SITE_REF_KEY:
        return f"genome/{sample}.bam"
    return str(INTERNALDIR / f"bam/{sample}.{reftype}.bam")


def _lifted_refs() -> list:
    """References with a ``liftover`` target, as ``(key, target)`` pairs.

    Any reference can declare ``liftover: <target>`` (not just transcript);
    each is lifted to the target's coordinates before site calling.
    """
    return [
        (k, str(r.get("liftover")))
        for k, r in REF.items()
        if r.get("liftover") and k in LAYER_KEYS
    ]

# Bind a FASTA and an optional engine-specific index prefix.
def _layer_ref_binding(key: str) -> str:
    fa = REF_BY_LAYER[key]
    layer = next((l for l in _pipeline_layers if l.get("key") == key), {})
    engine = str(layer.get("engine", ""))
    idx_field = engine.replace("-", "_")
    idx = REF.get(key, {}).get(idx_field) or REF.get(key, {}).get("index")
    if idx:
        return f"{fa}:{idx}"
    return fa


def is_pe(sample, rn):
    """True if the sample/run is paired-end (has both R1 and R2)."""
    return len(SAMPLE2DATA[sample][rn]) == 2


def get_lib_subdir(sample, rn):
    """'PE' or 'SE' subdirectory for the sample/run."""
    return "PE" if is_pe(sample, rn) else "SE"


def is_unstranded(sample):
    """True if the sample's adapter scheme is unstranded.

    The cutseq grammar uses `:` as the unstranded separator (e.g. the built-in
    UNSTRANDED scheme `...XX:XX...`), while `+`/`-` are sense/antisense.
    """
    scheme = SAMPLE2ADAPTER[sample]
    return ":" in scheme or scheme.upper() == "UNSTRANDED"
