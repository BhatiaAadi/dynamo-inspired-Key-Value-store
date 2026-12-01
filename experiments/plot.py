"""Aggregate the experiment CSVs into results/summary.md and draw results/plots/*.png."""

from __future__ import annotations

import csv
import statistics as st
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

from common import N, QUORUMS, RESULTS, pct  # noqa: E402

PLOTS = RESULTS / "plots"
SURFACE = "#fcfcfb"
INK = "#0b0b0b"
INK2 = "#52514e"
GRID = "#e4e3df"
S1, S2, S3 = "#2a78d6", "#eb6834", "#1baf7a"
SEQ = LinearSegmentedColormap.from_list("seq_blue", ["#eef5fd", "#9ec5f4", "#3987e5", "#1c5cab", "#0d366b"])

plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": GRID, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "text.color": INK, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.axisbelow": True, "axes.grid.axis": "y", "axes.spines.top": False, "axes.spines.right": False,
    "font.size": 10, "axes.titlesize": 11, "axes.titleweight": "bold", "legend.frameon": False,
})


def load(name):
    with open(RESULTS / name) as f:
        return list(csv.DictReader(f))


def qlabel(r, w):
    return f"R{r}W{w}"


def save(fig, name):
    PLOTS.mkdir(parents=True, exist_ok=True)
    fig.savefig(PLOTS / name, dpi=180, bbox_inches="tight")
    plt.close(fig)


def bars(ax, xs, series, width=0.38, mark_zero=False):
    """series: list of (label, values, color). Thin bars with a surface gap."""
    n = len(series)
    for i, (label, vals, color) in enumerate(series):
        off = (i - (n - 1) / 2) * width
        ax.bar([x + off for x in xs], vals, width=width, color=color, label=label,
               edgecolor=SURFACE, linewidth=2)
        if mark_zero:
            for x, v in zip(xs, vals):
                if v == 0:
                    ax.text(x + off, 1, "0", ha="center", va="bottom", fontsize=8, color=INK2)


# ----------------------------------------------------------------------------- E3

def e3(md):
    rows = load("e3_quorum_sweep.csv")
    stale, getlat, putlat = {}, defaultdict(list), defaultdict(list)
    counts = {}
    for r, w in QUORUMS:
        rs = [x for x in rows if int(x["R"]) == r and int(x["W"]) == w]
        reads = [x for x in rs if x["op"] == "get" and x["ok"] == "1" and x["stale"] != ""]
        stale[(r, w)] = 100 * sum(int(x["stale"]) for x in reads) / max(1, len(reads))
        counts[(r, w)] = len(reads)
        for x in rs:
            (getlat if x["op"] == "get" else putlat)[(r, w)].append(float(x["latency_ms"]))

    fig, ax = plt.subplots(figsize=(4.6, 4.0))
    grid = [[stale[(r, w)] for w in range(1, N + 1)] for r in range(1, N + 1)]
    vmax = max(1.0, max(max(g) for g in grid))
    ax.imshow(grid, cmap=SEQ, vmin=0, vmax=vmax, origin="lower")
    ax.grid(False)
    for r in range(1, N + 1):
        for w in range(1, N + 1):
            v = grid[r - 1][w - 1]
            ax.text(w - 1, r - 1, f"{v:.2f}%", ha="center", va="center", fontsize=10,
                    color="white" if v > vmax * 0.55 else INK, fontweight="bold" if r + w > N else "normal")
            if r + w > N:
                ax.add_patch(plt.Rectangle((w - 1.46, r - 1.46), 0.92, 0.92, fill=False,
                                           edgecolor=INK2, linewidth=1.2, linestyle=(0, (3, 2))))
    ax.set_xticks(range(N), [f"W={w}" for w in range(1, N + 1)])
    ax.set_yticks(range(N), [f"R={r}" for r in range(1, N + 1)])
    ax.set_title("Stale-read rate by quorum (N = 3)")
    ax.text(0, -0.2, "Dashed cells: R + W > N (read and write quorums overlap)",
            transform=ax.transAxes, fontsize=8, color=INK2)
    save(fig, "e3_stale_reads.png")

    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9, 3.6), sharey=False)
    xs = list(range(1, N + 1))
    g50 = [pct(sum((getlat[(r, w)] for w in xs), []), 0.5) for r in xs]
    g99 = [pct(sum((getlat[(r, w)] for w in xs), []), 0.99) for r in xs]
    p50 = [pct(sum((putlat[(r, w)] for r in xs), []), 0.5) for w in xs]
    p99 = [pct(sum((putlat[(r, w)] for r in xs), []), 0.99) for w in xs]
    bars(a1, xs, [("p50", g50, S1), ("p99", g99, S2)])
    bars(a2, xs, [("p50", p50, S1), ("p99", p99, S2)])
    a1.set_xticks(xs, [f"R={r}" for r in xs]); a1.set_ylabel("latency (ms)"); a1.set_title("Read latency vs R")
    a2.set_xticks(xs, [f"W={w}" for w in xs]); a2.set_ylabel("latency (ms)"); a2.set_title("Write latency vs W")
    a1.legend(loc="upper left")
    save(fig, "e3_latency.png")

    md.append("## E3: quorum sweep (no partition)\n")
    md.append("| R | W | R+W>N | reads checked | stale-read % | read p50 ms | read p99 ms | write p50 ms | write p99 ms |")
    md.append("|---|---|---|---|---|---|---|---|---|")
    for r, w in QUORUMS:
        md.append(f"| {r} | {w} | {'yes' if r + w > N else 'no'} | {counts[(r, w)]} | {stale[(r, w)]:.2f} | "
                  f"{pct(getlat[(r, w)], .5):.1f} | {pct(getlat[(r, w)], .99):.1f} | "
                  f"{pct(putlat[(r, w)], .5):.1f} | {pct(putlat[(r, w)], .99):.1f} |")
    md.append("")


# ----------------------------------------------------------------------------- E1

def e1(md):
    rows = load("e1_concurrent.csv")
    agg = defaultdict(lambda: defaultdict(list))
    for x in rows:
        key = (x["sweep"], int(x["R"]), int(x["W"]), int(x["K"]))
        if x["op"] in ("read_after", "truth"):
            agg[key][x["op"]].append(int(x["versions"]))
        elif x["op"] in ("get", "put"):
            agg[key][x["op"] + "_lat"].append(float(x["latency_ms"]))
            agg[key][x["op"] + "_ok"].append(int(x["ok"]))

    rw = [("RW", r, w, 4) for r, w in QUORUMS]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 3.8), gridspec_kw={"width_ratios": [1.6, 1]})
    xs = list(range(len(rw)))
    ret = [st.mean(agg[k]["read_after"]) for k in rw]
    tru = [st.mean(agg[k]["truth"]) for k in rw]
    bars(a1, xs, [("returned by read", ret, S1), ("true concurrent versions", tru, S2)])
    a1.set_xticks(xs, [qlabel(k[1], k[2]) for k in rw])
    a1.set_ylabel("versions (mean over trials)")
    a1.set_title("4 concurrent writers: versions a read returns")
    a1.legend(loc="upper center", bbox_to_anchor=(0.5, -0.1), ncol=2)

    ks = sorted(k[3] for k in agg if k[0] == "K")
    kk = [("K", 2, 2, k) for k in ks]
    a2.plot(ks, [st.mean(agg[k]["truth"]) for k in kk], color=S2, linewidth=2, marker="o", markersize=8,
            markeredgecolor=SURFACE, markeredgewidth=2, label="true concurrent versions")
    a2.plot(ks, [st.mean(agg[k]["read_after"]) for k in kk], color=S1, linewidth=2, marker="o", markersize=8,
            markeredgecolor=SURFACE, markeredgewidth=2, label="returned (R=2, W=2)", linestyle=(0, (4, 2)))
    a2.set_xscale("log", base=2)
    a2.set_xticks(ks, [str(k) for k in ks])
    a2.set_xlabel("concurrent writers K")
    a2.set_ylabel("versions (mean)")
    a2.set_title("Conflicts grow with concurrency")
    a2.legend(loc="upper left")
    save(fig, "e1_concurrent_versions.png")

    md.append("## E1: concurrent updates (K = 4 writers per trial)\n")
    md.append("| R | W | trials | true versions | returned (mean) | reads returning all | read p50 ms | write p50 ms | write success % |")
    md.append("|---|---|---|---|---|---|---|---|---|")
    for k in rw:
        a = agg[k]
        full = sum(1 for got, t in zip(a["read_after"], a["truth"]) if got == t)
        md.append(f"| {k[1]} | {k[2]} | {len(a['truth'])} | {st.mean(a['truth']):.2f} | {st.mean(a['read_after']):.2f} | "
                  f"{full}/{len(a['truth'])} | {pct(a['get_lat'], .5):.1f} | {pct(a['put_lat'], .5):.1f} | "
                  f"{100 * st.mean(a['put_ok']):.0f} |")
    md.append("\nConcurrency sweep at R = W = 2:\n")
    md.append("| K | true versions | returned (mean) |")
    md.append("|---|---|---|")
    for k in kk:
        md.append(f"| {k[3]} | {st.mean(agg[k]['truth']):.2f} | {st.mean(agg[k]['read_after']):.2f} |")
    md.append("")


# ----------------------------------------------------------------------------- E2

def e2(md):
    ops = load("e2_partition_ops.csv")
    ver = load("e2_partition_verify.csv")
    avail = defaultdict(list)
    lat = defaultdict(list)
    for x in ops:
        k = (int(x["R"]), int(x["W"]), x["side"], x["op"])
        avail[k].append(int(x["ok"]))
        lat[k].append(float(x["latency_ms"]))

    # Availability is all-or-nothing per cell, so a grid of outcomes says more than bars.
    # Reads depend only on R and writes only on W, so each cell pools the 3 settings of the
    # other quorum.
    by_q = defaultdict(list)
    for x in ops:
        q = int(x["R"]) if x["op"] == "get" else int(x["W"])
        by_q[(x["side"], x["op"], q)].append(int(x["ok"]))
    fig, ax = plt.subplots(figsize=(7.2, 2.6))
    ax.set_xlim(-0.6, 7.6)
    ax.set_ylim(-1.7, 1.3)
    ax.axis("off")
    for col0, op, head in ((0, "get", "Reads: R ="), (4, "put", "Writes: W =")):
        ax.text(col0 + 1, 1.05, head, ha="center", va="center", fontsize=11, fontweight="bold")
        for q in (1, 2, 3):
            ax.text(col0 + q - 1, 0.62, str(q), ha="center", va="center", fontsize=10, color=INK2)
            for row, side in ((0, "minority"), (-1, "majority")):
                vals = by_q[(side, op, q)]
                rate = sum(vals) / len(vals)
                okc, badc = "#0f8a5f", "#c0392b"
                face = "#e3f4ec" if rate == 1 else ("#fbe7e5" if rate == 0 else "#fdf3d8")
                ax.add_patch(plt.Rectangle((col0 + q - 1.45, row - 0.42), 0.9, 0.84, facecolor=face,
                                           edgecolor=SURFACE, linewidth=2))
                label = "\u2713" if rate == 1 else ("\u2717" if rate == 0 else f"{100 * rate:.0f}%")
                ax.text(col0 + q - 1, row, label, ha="center", va="center", fontsize=15, fontweight="bold",
                        color=okc if rate == 1 else (badc if rate == 0 else INK))
    for row, side, nodes in ((0, "minority", "{n1}"), (-1, "majority", "{n2, n3}")):
        ax.text(-0.6, row + 0.1, side, ha="right", va="center", fontsize=10)
        ax.text(-0.6, row - 0.18, nodes, ha="right", va="center", fontsize=8, color=INK2)
    n = len(by_q[("minority", "get", 1)])
    ax.text(3, -1.55, f"Each cell is {n} operations during the partition: \u2713 = all succeeded, "
            "\u2717 = all failed", ha="center", va="center", fontsize=8.5, color=INK2)
    ax.set_title("Availability during a partition", fontsize=11, fontweight="bold", pad=2)
    save(fig, "e2_availability.png")

    md.append("## E2: partition {n1} | {n2, n3}, divergent writes, heal, verify\n")
    md.append("| R | W | side | read success % | write success % | read p50 ms | write p50 ms |")
    md.append("|---|---|---|---|---|---|---|")
    for r, w in QUORUMS:
        for side in ("minority", "majority"):
            md.append(f"| {r} | {w} | {side} | {100 * st.mean(avail[(r, w, side, 'get')]):.0f} | "
                      f"{100 * st.mean(avail[(r, w, side, 'put')]):.0f} | {pct(lat[(r, w, side, 'get')], .5):.1f} | "
                      f"{pct(lat[(r, w, side, 'put')], .5):.1f} |")
    md.append("\nVerification after heal (per quorum setting, summed over trials):\n")
    md.append("| R | W | trials | rule held | acked writes all kept | siblings after heal (mean) | "
              "unacked items kept (mean) | convergence s (mean) |")
    md.append("|---|---|---|---|---|---|---|---|")
    for r, w in QUORUMS:
        vs = [v for v in ver if int(v["R"]) == r and int(v["W"]) == w]
        md.append(f"| {r} | {w} | {len(vs)} | {sum(int(v['rule_holds']) for v in vs)}/{len(vs)} | "
                  f"{sum(int(v['acked_writes_all_kept']) for v in vs)}/{len(vs)} | "
                  f"{st.mean(int(v['siblings_after_heal']) for v in vs):.1f} | "
                  f"{st.mean(int(v['unacked_items_kept']) for v in vs):.1f} | "
                  f"{st.mean(float(v['converge_s']) for v in vs):.2f} |")
    total = len(ver)
    held = sum(int(v["rule_holds"]) for v in ver)
    md.append(f"\n**Declared rule held in {held}/{total} partition trials.**\n")


def main():
    md = ["# Results summary (generated by experiments/plot.py)\n"]
    e1(md)
    e2(md)
    e3(md)
    (RESULTS / "summary.md").write_text("\n".join(md))
    print(f"wrote {RESULTS / 'summary.md'} and plots in {PLOTS}")


if __name__ == "__main__":
    main()
