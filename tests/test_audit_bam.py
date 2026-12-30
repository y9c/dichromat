import tempfile
import unittest
from pathlib import Path

import pysam

from tests.release.audit_bam import audit_records, sample_row


def record(name, flag=0, nh=1, hi=0):
    r = pysam.AlignedSegment()
    r.query_name = name
    r.reference_id = 0
    r.reference_start = 10
    r.flag = flag
    r.cigarstring = "5M"
    r.query_sequence = "AAAAA"
    for key, value in (("NH", nh), ("HI", hi)):
        if value is not None:
            r.set_tag(key, value)
    return r


class Audit(unittest.TestCase):
    def test_end_multiplicity(self):
        result = audit_records(
            [
                record("x", 99, 2, 3),
                record("x", 355, 2, 3),
                record("x", 147, 1, 3),
                record("x", 2147, None, None),
                record("y", 4, None, None),
            ],
            4,
        )
        self.assertEqual(result["final_templates"], 1)
        self.assertEqual(result["final_ends"], 2)
        self.assertEqual(result["supplementary_records"], 1)
        self.assertEqual(result["unmapped_records"], 1)
        for key in (
            "missing_NH",
            "missing_HI",
            "incomplete_NH",
            "excess_hits",
            "multiple_primary",
            "malformed_HI",
        ):
            self.assertEqual(result[key], 0, key)

    def test_issues(self):
        result = audit_records(
            [
                record("a", 0, None, None),
                record("b", 0, 0, "bad"),
                record("c", 256, 3),
                record("d"),
                record("d"),
                record("e", 0, 1, 0),
                record("e", 256, 2, 1),
                record("f", 2048),
                record("g", 193),
            ],
            2,
        )
        for key in (
            "missing_NH",
            "missing_HI",
            "malformed_NH",
            "malformed_HI",
            "incomplete_NH",
            "excess_hits",
            "missing_primary",
            "multiple_primary",
            "conflicting_NH",
            "conflicting_HI",
            "supplementary_only_ends",
            "invalid_end_records",
        ):
            self.assertEqual(result[key], 1, key)

    def test_release_layout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "hp"
            stats = root / "internal_files/stats"
            (stats / "map/hp").mkdir(parents=True)
            (stats / "count").mkdir()
            (root / "genome").mkdir()
            (root / "config.yaml").write_text("mapping: {layers: [{key: genome}]}")
            (stats / "map/hp/test.summary").write_text(
                "Total reads: 10\nAligned 0 time: 2\n"
            )
            (stats / "count/hp.tsv").write_text(
                "Raw\t12\nClean\t10\nGenome_Passed\t7\nGenome_Dedup\t1\n"
            )
            (root / "stats.tsv").write_text("hp\t12\t10\t8\t80.0\t7\t1\t0\n")
            path = str(root / "genome/hp.bam")
            with pysam.AlignmentFile(
                path, "wb", header={"SQ": [{"SN": "1", "LN": 200}]}
            ) as out:
                out.write(record("x", hi=None))
            pysam.index(path)
            row = sample_row(root)
            self.assertEqual(row["pre_mapped_all_layers"], 8)
            self.assertEqual(row["final_templates"], 1)
            self.assertEqual(row["missing_HI"], 1)
            self.assertEqual(row["status"], "ok")
            (root / "config.yaml").write_text(
                "mapping: {layers: [{key: genes}, {key: genome}]}"
            )
            self.assertEqual(sample_row(root)["status"], "missing_HI")
