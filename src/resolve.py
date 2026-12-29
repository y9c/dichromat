"""Resolve exact transcript duplicates using independently anchored fragment counts."""

from collections import Counter, defaultdict
import pysam


def replacements(bam, fa):
    hits = Counter()
    possible = set()
    with pysam.AlignmentFile(bam) as src:
        for r in src:
            if r.flag & 0xF04 or not r.is_read1 or not r.is_proper_pair:
                continue
            if 10 <= r.mapping_quality < 255:
                hits[r.reference_name] += 1
            elif not r.mapping_quality:
                possible.add(r.reference_name)
    weak = {t for t in possible if hits[t] < 10}
    strong = {t for t in hits if hits[t] >= 10}
    if not weak or not strong:
        return {}
    seeds = defaultdict(list)
    with pysam.FastaFile(fa) as ref:
        seq = {t: ref.fetch(t).upper() for t in strong | weak}
    moves = {}
    with pysam.AlignmentFile(bam) as src:
        for r in src:
            if (
                r.flag & 0xF04
                or r.is_read2
                or r.mapping_quality
                or r.reference_name not in weak
            ):
                continue
            if (
                not r.is_paired
                or not r.is_proper_pair
                or r.next_reference_id != r.reference_id
            ):
                continue
            a = min(r.reference_start, r.next_reference_start)
            size = abs(r.template_length)
            if (
                a < 0
                or size < 25
                or size > 1000
                or a + size > len(seq[r.reference_name])
            ):
                continue
            span = seq[r.reference_name][a : a + size]
            if not set(span) <= set("ACGT"):
                continue
            seeds[span[:25]]
            moves[r.query_name] = (r.reference_name, a, a + size)
    if not seeds:
        return {}
    for t in sorted(strong):
        s = seq[t]
        for i in range(len(s) - 24):
            a = seeds.get(s[i : i + 25])
            if a is not None and len(a) < 3:
                a.append((t, i))
    result = {}
    for q, (t, a, b) in moves.items():
        span = seq[t][a:b]
        candidates = seeds[span[:25]]
        if len(candidates) >= 3:
            continue
        options = [(u, i - a) for u, i in candidates if seq[u].startswith(span, i)]
        if len(options) == 1 and hits[options[0][0]] >= max(10, 100 * hits[t]):
            result[q] = (t, a, b, *options[0])
    return result


def resolve(group, moves):
    pair = list(group)
    if len(pair) != 2 or pair[0].is_read1 == pair[1].is_read1:
        return pair
    move = moves.get(pair[0].query_name)
    if not move:
        return pair
    source, a, b, dest, delta = move
    for r in pair:
        if (
            r.flag & 0xF04
            or not r.is_proper_pair
            or r.mapping_quality
            or r.reference_name != source
            or r.next_reference_name != source
            or r.reference_start < a
            or r.reference_end > b
            or r.has_tag("SA")
            or r.has_tag("XA")
            or (r.has_tag("NH") and r.get_tag("NH") != 1)
        ):
            return pair
    for r in pair:
        r.reference_id = r.next_reference_id = r.header.get_tid(dest)
        r.reference_start += delta
        r.next_reference_start += delta
    return pair
