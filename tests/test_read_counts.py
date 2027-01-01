import gzip
import json

import pytest

from src.read_counts import passthrough


@pytest.mark.parametrize("threads", [1, 2])
def test_mixed_mate_compression(tmp_path, threads):
    left, right, a, b, report = [tmp_path / x for x in ("l", "r", "a", "b", "report")]
    left.write_bytes(b"@x/1\nAC\n+\nII\n")
    right.write_bytes(gzip.compress(b"@x/2\nG\n+\nI\n"))
    passthrough(report, left, a, right, b, threads=threads)
    assert gzip.decompress(a.read_bytes()) == left.read_bytes()
    assert b.read_bytes() == right.read_bytes()
    assert json.loads(report.read_text())["basepair_counts"] == {
        "input_read1": 2, "input_read2": 1, "output_read1": 2, "output_read2": 1,
    }
    left.write_bytes(left.read_bytes() * 2)
    with pytest.raises(ValueError, match="mate counts differ"):
        passthrough(tmp_path / "bad", left, a, right, b, threads=threads)
    assert not (tmp_path / "bad").exists()
