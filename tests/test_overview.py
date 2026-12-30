from src.overview import build
from src.mqc_mapping import parse_dedup_log


def test_overview(tmp_path):
    root = tmp_path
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
    from src.diagnostics import composition, quality, evidence_grid
    from src.figures import read_plots

    assert "Fragment outcomes" in composition(
        "s", {"Raw": 10, "Clean": 8, "Genome_Passed": 6, "Genome_Dedup": 5}
    )
    assert "Inconsistent" in composition("s", {"Raw": 1, "Clean": 2})
    assert "P90 40" in quality(
        "R1", ("pass", [], [["1-5", "29", "30", "27", "33", "20", "40"]])
    )
    assert "90–100%" in evidence_grid({(4, 9): 1})
    assert not evidence_grid({})
    write(
        "internal_files/qc/unmapped/s_R1/fastqc_data.txt",
        ">>Sequence Length Distribution\tpass\n#Length\tCount\n20-25\t3\n26-30\t1\n>>END_MODULE\n",
    )
    plots, _ = read_plots(root / "internal_files/qc", "SE/s", "unmapped")
    assert "Cycle 26 · R1 25" in "".join(plots)
    f.write_text("")
    assert "—" in build(root, "A", {"SE/s": "s"})

    from src.figures import figures

    write(
        "internal_files/qc/trimmed/s_R1/fastqc_data.txt",
        "##FastQC\t0.11\n>>Sequence Length Distribution\tpass\n#Length\tCount\n20\t2\n21\t6\n>>END_MODULE\n",
    )
    head, trim, _, _ = figures(root, {"SE/s": "s"})
    assert "Read length" in head and "Reads reaching cycle" in trim
    assert "Insert size" not in head
    write("internal_files/qc/trimming/PE/s_mqc.tsv", '{"read_counts":{"input":10}}')
    write(
        "internal_files/qc/rnaseq/s.fragmentSizes.txt",
        "Fragment Size\tCount\n0\t10\n43\t5\n50\t1\n",
    )
    assert "median 43 nt" in figures(root, {"PE/s": "s"})[0]

    from src.read_counts import passthrough, totals

    fq = write("reads.fq", "@r\nACGT\n+\nIIII\n")
    gz = str(root / "reads.fq.gz")
    meta = root / "counts.json"
    passthrough(meta, str(fq), gz)
    passthrough(root / "paired.json", gz, str(root / "r1.gz"), gz, str(root / "r2.gz"))
    assert totals([meta, root / "paired.json"]) == (2, 2)

    from src.overview import render

    write(
        "report_sites/filtered.tsv.audit.json",
        '{"eligible":30,"depth":21,"fraction":2,"kept":0,"min_depth":10,"min_ratio":0.1}',
    )
    page = render(root, "C", {"SE/s": "s"}, [""] * 5, "", "", "test")
    assert "Candidate screen" in page and "Cycle 26" in page
    assert page.count('class="panel"') == 6

    from src.diagnostics import cycle_plot, retention, assignment

    q = cycle_plot("Phred", [("R1", ("pass", [], [["1-3", "30"], ["4-7", "31"]]))])
    assert "Cycle 1–3" in q and "Cycle 4–7" in q and ">5.5<" not in q
    length = cycle_plot(
        "Length", [("R1", ("pass", [], [["20", "2"], ["21", "6"]]))], True
    )
    assert "25.00%" in length and "75.00%" in length
    assert "Sequencing report" in page
    assert retention([10, 8, 6, 6, 5]) and not retention([0] * 5)
    from collections import Counter

    assert "75.00%" in assignment(Counter(genome=6), 8, 6)
