"""Audit single-run release samples. Run python tests/release/audit_bam.py results.

Counters ending in _records count alignments. Tag and primary diagnostics count
mapped read ends, excluding supplementary segments. PrismAlign HI identifies
the zero-based reference layer, not a placement ordinal. Missing NH or missing
multi-layer HI is reported separately from inconsistent retained hit sets.
"""

import argparse
import csv
import re
import sys
from collections import Counter, defaultdict
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

import pysam
import yaml

FIELDS = [
    "unmapped_records",
    "supplementary_records",
    "secondary_records",
    "primary_records",
    "final_target_F384",
    "invalid_end_records",
    "final_templates",
    "final_ends",
    "final_primary_r1_or_se",
    "supplementary_only_ends",
    "missing_primary",
    "multiple_primary",
    "missing_NH",
    "malformed_NH",
    "conflicting_NH",
    "incomplete_NH",
    "excess_hits",
    "missing_HI",
    "malformed_HI",
    "conflicting_HI",
]
ERRORS = [
    "invalid_end_records",
    "supplementary_only_ends",
    "missing_primary",
    "multiple_primary",
    "missing_NH",
    "malformed_NH",
    "conflicting_NH",
    "incomplete_NH",
    "excess_hits",
    "malformed_HI",
    "conflicting_HI",
]


def check_end(hits, layers, counts):
    primary = sum(not r.is_secondary for r in hits)
    if not primary:
        counts["missing_primary"] += 1
    elif primary > 1:
        counts["multiple_primary"] += 1
    for tag in ("NH", "HI"):
        values = [r.get_tag(tag) for r in hits if r.has_tag(tag)]
        if len(values) < len(hits):
            counts["missing_" + tag] += 1
        if any(
            type(v) is not int or (v < 1 if tag == "NH" else not 0 <= v < layers)
            for v in values
        ):
            counts["malformed_" + tag] += 1
        elif len(set(values)) > 1:
            counts["conflicting_" + tag] += 1
        elif tag == "NH" and len(values) == len(hits):
            if values[0] > len(hits):
                counts["incomplete_NH"] += 1
            elif values[0] < len(hits):
                counts["excess_hits"] += 1


def audit_records(records, layers):
    """Input must be grouped by exact QNAME, including both mates."""
    counts = Counter(dict.fromkeys(FIELDS, 0))
    for _, group in groupby(records, key=lambda r: r.query_name):
        ends = defaultdict(list)
        split = set()
        for r in group:
            counts["final_target_F384"] += int(not (r.flag & 384))
            if r.is_unmapped:
                counts["unmapped_records"] += 1
                continue
            if r.is_paired != (r.is_read1 != r.is_read2) or (r.is_read1 and r.is_read2):
                counts["invalid_end_records"] += 1
                continue
            end = r.flag & 192
            if r.is_supplementary:
                split.add(end)
                counts["supplementary_records"] += 1
                continue
            if r.is_secondary:
                counts["secondary_records"] += 1
            else:
                counts["primary_records"] += 1
                counts["final_primary_r1_or_se"] += int(not r.is_read2)
            ends[end].append(r)
        counts["supplementary_only_ends"] += len(split - ends.keys())
        counts["final_templates"] += bool(ends)
        counts["final_ends"] += len(ends)
        for hits in ends.values():
            check_end(hits, layers, counts)
    return counts


def sample_row(root):
    stats = root / "internal_files/stats"
    (summary,) = stats.glob("map/*/*.summary")
    (count_path,) = stats.glob("count/*.tsv")
    (path,) = (root / "genome").glob("*.bam")
    mapping = summary.read_text()
    ((unit, total),) = re.findall(r"Total (reads|pairs): (\d+)", mapping)
    (missing,) = re.findall(r"\b0 time: (\d+)", mapping)
    clean = int(total)
    mapped = clean - int(missing)
    with count_path.open() as f:
        stats = {k: int(v) for k, v in csv.reader(f, delimiter="\t")}
    if ("Transcript_Passed" in stats) != ("Transcript_Dedup" in stats):
        raise ValueError(f"Incomplete transcript counts in {root}")
    target = stats["Genome_Passed"] + stats.get("Transcript_Passed", 0)
    retained = stats["Genome_Dedup"] + stats.get("Transcript_Dedup", 0)
    layers = len(
        yaml.safe_load((root / "config.yaml").read_text())["mapping"]["layers"]
    )
    if not layers or not (
        0 <= retained <= target
        and 0 <= mapped <= clean == stats["Clean"] <= stats["Raw"]
    ):
        raise ValueError(f"Invalid stage counts or configuration in {root}")
    # Same -F 384 layer counts as the workflow. They can include supplementary
    # or unmapped records. Neither these nor the projected final BAM replace
    # the all-layer pre-deduplication mapping summary.
    with pysam.AlignmentFile(path, "rb") as bam:
        bam.check_index()
    with TemporaryDirectory() as tmp:
        sorted_bam = str(Path(tmp) / "names.bam")
        pysam.sort("-N", "-m", "128M", "-o", sorted_bam, str(path))
        with pysam.AlignmentFile(sorted_bam, "rb") as bam:
            counts = audit_records(bam, layers)
    errors = [key for key in ERRORS if counts[key]]
    if layers > 1 and counts["missing_HI"]:
        errors.append("missing_HI")
    if not counts["final_ends"] and retained:
        errors.append("empty_final")
    if counts["final_templates"] > mapped:
        errors.append("more_templates_than_mapped")
    score = root / "stats.tsv"
    if score.exists():
        fields = score.read_text().strip().split("\t")
        if (
            fields[:4] != [root.name, str(stats["Raw"]), str(clean), str(mapped)]
            or int(fields[5]) != target
        ):
            errors.append("score_mismatch")
    return {
        "sample": root.name,
        "unit": unit,
        "clean": clean,
        "pre_mapped_all_layers": mapped,
        "pre_target_F384": target,
        "dedup_target_F384": retained,
        "projection_delta_F384": counts["final_target_F384"] - retained,
        "layers": layers,
        **counts,
        "status": ",".join(errors) or "ok",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("samples", nargs="*", help="Default to all six release samples")
    args = parser.parse_args()
    writer = None
    failed = False
    for sample in args.samples or ["hp", "dna", "ubs", "etam", "cam", "mixed"]:
        try:
            row = sample_row(args.results / sample)
        except (
            OSError,
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            pysam.SamtoolsError,
            yaml.YAMLError,
        ) as error:
            print(f"{sample}: {error}", file=sys.stderr)
            failed = True
            continue
        if writer is None:
            writer = csv.DictWriter(
                sys.stdout, row, delimiter="\t", lineterminator="\n"
            )
            writer.writeheader()
        writer.writerow(row)
        failed |= row["status"] != "ok"
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
