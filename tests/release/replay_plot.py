"""Paired mapping by read cap and site accuracy on the uncapped replay."""


def draw(rows, full, cells, svg, label, path):
    ink, muted = "#17354a", "#526f80"
    path("M30 592H1360", "#d6e5ea", 1)
    label(30, 626, "Paired mapping", 21, ink, True)
    label(30, 650, "Original lengths", 16, muted)
    label(460, 626, "Read length cap per mate (nt)", 18, ink, True, "middle")
    path("M734 607V878", "#d6e5ea", 1)
    for tick in range(95, 101):
        y = 833 - (tick - 95) * 32
        path(f"M203 {y}H707", "#e0eaef", 1)
        label(185, y + 5, tick, 15, muted, False, "end")
    for i, r in enumerate(rows):
        label(220 + 52 * i, 862, r["nt"], 16, muted, True, "middle")

    for k, (name, color, den, num, base, caption) in enumerate(
        [
            (
                "Precision",
                "#007e78",
                "reported",
                "tp",
                "calls",
                "Reported depth × A fraction",
            ),
            (
                "Recall",
                "#765a9d",
                "inputs",
                "hits",
                "deep",
                "True depth × m⁶A fraction",
            ),
        ]
    ):

        def mark(x, y):
            if k:
                svg.append(
                    f'<rect x="{x - 4}" y="{y - 4}" width="8" height="8" fill="{color}"/>'
                )
            else:
                svg.append(f'<circle cx="{x}" cy="{y}" r="4.5" fill="{color}"/>')

        y = 689 + 102 * k
        path(f"M31 {y - 5}h24", color, 3)
        mark(43, y - 5)
        label(64, y, name, 17, color, True)
        label(
            30, y + 34, f"{int(full['correct']) / int(full[den]):.2%}", 32, color, True
        )
        pts = []
        for i, r in enumerate(rows):
            v = 100 * int(r["correct"]) / int(r[den])
            if not 95 <= v <= 100:
                raise ValueError("Adjust mapping scale")
            pts.append((220 + 52 * i, 833 - (v - 95) * 32, v))
        path("M" + " L".join(f"{x} {y:.2f}" for x, y, v in pts), color, 2.8)
        for x, y, v in pts:
            mark(x, y)
            label(x, y + (22 if k else -11), f"{v:.2f}", 14, color, True, "middle")

        x0 = 822 + 306 * k
        group = [r for r in cells if r["metric"] == name]
        a, b = int(full[num]), int(full[base])
        if (
            sum(int(r["correct"]) for r in group),
            sum(int(r["total"]) for r in group),
        ) != (a, b):
            raise ValueError(name)
        label(
            x0 + 112,
            614,
            f"Site {name.lower()}   {a / b:.2%}",
            20,
            color,
            True,
            "middle",
        )
        population = "true sites ≥20×" if k else "reported sites"
        label(x0 + 112, 635, f"{a}/{b} {population}", 15, ink, False, "middle")
        label(x0 + 112, 655, caption, 14, muted, False, "middle")
        depths = [20 if k else 1, 50, 100, 200]
        levels = [0, 10, 20, 50]
        for i, t in enumerate(["20–49" if k else "1–49", "50–99", "100–199", "≥200"]):
            label(x0 - 7, 818 - i * 43, t, 14, muted, False, "end")
        for i, t in enumerate(["<10%", "10–19", "20–49", "≥50%"]):
            label(x0 + 28 + 56 * i, 862, t, 14, muted, True, "middle")
        for r in group:
            x = x0 + 56 * levels.index(int(r["pct_min"]))
            y = 794 - 43 * depths.index(int(r["depth_min"]))
            n, d = int(r["correct"]), int(r["total"])
            if not 0 <= n <= d:
                raise ValueError(r)
            v = n / d if d else 0
            rgb = bytes.fromhex(color[1:])
            bg = (
                "#"
                + "".join(
                    f"{round(l + (h - l) * v):02x}"
                    for l, h in zip((232, 244, 246), rgb)
                )
                if d
                else "#f3f5f7"
            )
            fg = "white" if v > 0.58 else ink
            svg.append(
                f'<rect x="{x}" y="{y}" width="53" height="40" rx="3" fill="{bg}"/>'
            )
            if d:
                label(x + 26.5, y + 17, f"{v:.0%}", 15, fg, True, "middle")
                label(x + 26.5, y + 33, f"{n}/{d}", 13, fg, False, "middle")
            else:
                label(x + 26.5, y + 25, "n=0", 13, muted, False, "middle")
    path("M30 884H1360", "#dae6ea", 1)
    label(
        30,
        910,
        "Top · Target mapping and R1 counts by clean length. Time includes indexing. Orange dots flag bins with fewer than 500 reads.",
        16,
        muted,
    )
    label(
        30,
        936,
        "Sites · Original lengths, q ≤ 0.05. Precision uses all calls. Recall uses true sites at ≥20×. A cell with n=0 has no denominator.",
        16,
        muted,
    )
