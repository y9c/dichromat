from src.overview import build
from src.mqc_mapping import parse_dedup_log


def test_overview(root):
    def write(path, text):
        f = root / path
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(text)
        return f

    log = write(
        "s.genome.log",
        "Total reads processed: 2,000\nDuplicates removed: 60\nContigs processed: 51\nDeduplication rate: 3.00%\n",
    )
    counts = parse_dedup_log(str(log))
    assert (
        counts["Total_Reads"],
        counts["Duplicates"],
        counts["Duplication_Rate"],
    ) == (2000, 60, 3)
    write(
        "internal_files/stats/map/SE/s.summary",
        "Total reads: 8\nAligned 0 time: 2\nPer-layer claimed reads:\n genome: 6\n",
    )
    write(
        "internal_files/qc/trimming/SE/s_mqc.tsv",
        '{"read_counts":{"input":10},"barcode":null}',
    )
    write("internal_files/stats/count/s.tsv", "Genome_Passed\t6\nGenome_Dedup\t5\n")
    write("internal_files/stats/count/stale.tsv", "Genome_Dedup\t999\n")
    f = write("report_sites/filtered.tsv", "Motif3\tDepth_s\tUncon_s\n<x>\t20\t3\n")
    html = build(root, "C", {"SE/s": "s"})
    assert all(s in html for s in ("75.00%", "50.00%", "15.00%", "&lt;x&gt;", "C → T"))
    assert "999" not in html
    f.write_text("")
    assert "—" in build(root, "A", {"SE/s": "s"})
