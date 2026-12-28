#!/usr/bin/env python3
"""Render a clean dark-mode benchmark summary chart from `bench/bench.py --json` output.

Usage:
  uvx --with matplotlib python3 bench/plot.py bench.json media/benchmarks.png
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


BG = "#0b0d12"
CARD = "#12161f"
BORDER = "#222938"
TEXT = "#f3f4f6"
MUTED = "#9ca3af"
BLOOD = "#ef4444"
BLOOD_DIM = "#f87171"
RSYNC = "#64748b"
RSYNC_DIM = "#475569"
GRID = "#1e2534"


def style_ax(ax, title: str, subtitle: str) -> None:
    ax.set_facecolor(CARD)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    for spine in ("left", "bottom"):
        ax.spines[spine].set_color(BORDER)
        ax.spines[spine].set_linewidth(1.0)
    ax.tick_params(colors=MUTED, labelsize=9.5, length=0)
    ax.xaxis.grid(True, color=GRID, linestyle="-", linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    ax.set_title(title, loc="left", color=TEXT, fontsize=12.5, fontweight="bold", pad=22)
    ax.text(0.0, 1.035, subtitle, transform=ax.transAxes, color=MUTED, fontsize=9.0, va="bottom")


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: plot.py <bench.json> <out.png>", file=sys.stderr)
        return 2

    raw = json.loads(Path(sys.argv[1]).read_text())
    env = raw["env"]
    res = raw["results"]

    small = {r["tool"]: r for r in res["small_files"]}
    big = {r["tool"]: r for r in res["large_binary"]}
    http = {r["case"]: r for r in res["http_loopback"]}

    plt.rcParams["font.family"] = "sans-serif"
    plt.rcParams["font.sans-serif"] = ["SF Pro Display", "Inter", "Helvetica Neue", "DejaVu Sans"]

    fig = plt.figure(figsize=(14.0, 8.2), dpi=200, facecolor=BG)
    gs = fig.add_gridspec(2, 2, left=0.14, right=0.96, top=0.82, bottom=0.10, wspace=0.46, hspace=0.44)

    # Header
    fig.text(0.04, 0.94, "bsync (Blood 0.0.25) vs GNU rsync 3.5.2", color=TEXT, fontsize=20, fontweight="bold")
    fig.text(
        0.04,
        0.895,
        f"{env['cpu']}  ·  {env['os']}  ·  {env['bsync_size_mib']} native binary  ·  median of {res['runs']} runs",
        color=MUTED,
        fontsize=10.5,
    )

    # Legend pill top-right
    fig.patches.append(
        plt.Rectangle((0.76, 0.912), 0.014, 0.018, transform=fig.transFigure, facecolor=BLOOD, edgecolor="none")
    )
    fig.text(0.78, 0.913, "bsync (Blood)", color=TEXT, fontsize=10, fontweight="bold")
    fig.patches.append(
        plt.Rectangle((0.865, 0.912), 0.014, 0.018, transform=fig.transFigure, facecolor=RSYNC, edgecolor="none")
    )
    fig.text(0.885, 0.913, "GNU rsync 3.5.2", color=MUTED, fontsize=10)

    # ── Panel 1: 2,000 small files (latency, ms) ──
    ax1 = fig.add_subplot(gs[0, 0])
    style_ax(ax1, "2,000 files (23.8 MiB) — Latency", "Lower is better (ms)")
    cats1 = ["Full checksum\n(-c / -ac)", "10-file edit\n(incremental)", "No-op sync\n(unchanged)"]
    b_vals1 = [
        small["bsync run -c (c=8, full BLAKE3)"]["noop"]["median_ms"],
        small["bsync run (c=8, cached)"]["incr10"]["median_ms"],
        small["bsync run (c=8, cached)"]["noop"]["median_ms"],
    ]
    r_vals1 = [
        small["rsync -ac (checksum)"]["noop"]["median_ms"],
        small["rsync -a (mtime/size)"]["incr10"]["median_ms"],
        small["rsync -a (mtime/size)"]["noop"]["median_ms"],
    ]
    y1 = np.arange(len(cats1))
    h = 0.34
    ax1.barh(y1 + h / 2, b_vals1, height=h, color=BLOOD, zorder=3)
    ax1.barh(y1 - h / 2, r_vals1, height=h, color=RSYNC, zorder=3)
    ax1.set_yticks(y1)
    ax1.set_yticklabels(cats1, color=TEXT, fontsize=9.5)
    ax1.set_xlim(0, max(b_vals1 + r_vals1) * 1.38)
    for idx, (bv, rv) in enumerate(zip(b_vals1, r_vals1)):
        tag = f"  ({rv / bv:.1f}× faster)" if bv < rv else "  (BLAKE3)"
        rtag = "  (xxhash)" if rv < bv else ""
        ax1.text(bv + 2.2, idx + h / 2, f"{bv:.1f} ms{tag}", va="center", color=BLOOD_DIM if bv < rv else TEXT, fontsize=8.8, fontweight="bold")
        ax1.text(rv + 2.2, idx - h / 2, f"{rv:.1f} ms{rtag}", va="center", color=MUTED, fontsize=8.8)

    # ── Panel 2: 100 MiB binary (latency, ms) ──
    ax2 = fig.add_subplot(gs[0, 1])
    style_ax(ax2, "100 MiB random binary — Latency", "Lower is better (ms)")
    cats2 = ["Cold sync\n(checksum -c)", "Cold sync\n(default)", "No-op sync\n(unchanged)"]
    b_vals2 = [
        big["bsync run -c (full BLAKE3)"]["cold"]["median_ms"],
        big["bsync run (cached)"]["cold"]["median_ms"],
        big["bsync run (cached)"]["noop"]["median_ms"],
    ]
    r_vals2 = [
        big["rsync -ac (checksum)"]["cold"]["median_ms"],
        big["rsync -a (mtime/size)"]["cold"]["median_ms"],
        big["rsync -a (mtime/size)"]["noop"]["median_ms"],
    ]
    y2 = np.arange(len(cats2))
    ax2.barh(y2 + h / 2, b_vals2, height=h, color=BLOOD, zorder=3)
    ax2.barh(y2 - h / 2, r_vals2, height=h, color=RSYNC, zorder=3)
    ax2.set_yticks(y2)
    ax2.set_yticklabels(cats2, color=TEXT, fontsize=9.5)
    ax2.set_xlim(0, max(b_vals2 + r_vals2) * 1.35)
    for idx, (bv, rv) in enumerate(zip(b_vals2, r_vals2)):
        tag = f"  ({rv / bv:.1f}× faster)" if rv / bv >= 1.15 else ""
        ax2.text(bv + 3.0, idx + h / 2, f"{bv:.1f} ms{tag}", va="center", color=BLOOD_DIM if tag else TEXT, fontsize=8.8, fontweight="bold")
        ax2.text(rv + 3.0, idx - h / 2, f"{rv:.1f} ms", va="center", color=MUTED, fontsize=8.8)

    # ── Panel 3: Peak RSS memory (MiB) ──
    ax3 = fig.add_subplot(gs[1, 0])
    style_ax(ax3, "Peak Memory (RSS)", "Lower is better (MiB)")
    cats3 = ["bsync serve\n(2k files)", "HTTP stream\n(100 MiB)", "2,000 files\n(no-op -c)", "100 MiB cold\n(local)"]
    b_vals3 = [
        http["2,000 files -> bsync serve (c=8, -z zstd)"]["srv_rss_mib"],
        http["100 MiB --upload-mode stream (HTTP/1.1 sink)"]["cli_rss_mib"],
        small["bsync run -c (c=8, full BLAKE3)"]["noop"]["peak_rss_mib"],
        big["bsync run -c (full BLAKE3)"]["cold"]["peak_rss_mib"],
    ]
    r_vals3 = [
        None,
        None,
        small["rsync -ac (checksum)"]["noop"]["peak_rss_mib"],
        big["rsync -a (mtime/size)"]["cold"]["peak_rss_mib"],
    ]
    y3 = np.arange(len(cats3))
    for idx, (bv, rv) in enumerate(zip(b_vals3, r_vals3)):
        if rv is None:
            ax3.barh(idx, bv, height=0.42, color=BLOOD, zorder=3)
            ax3.text(bv + 0.25, idx, f"{bv:.1f} MiB", va="center", color=BLOOD_DIM, fontsize=8.8, fontweight="bold")
        else:
            ax3.barh(idx + h / 2, bv, height=h, color=BLOOD, zorder=3)
            ax3.barh(idx - h / 2, rv, height=h, color=RSYNC, zorder=3)
            ax3.text(bv + 0.25, idx + h / 2, f"{bv:.1f} MiB  ({rv / bv:.1f}× less)", va="center", color=BLOOD_DIM, fontsize=8.8, fontweight="bold")
            ax3.text(rv + 0.25, idx - h / 2, f"{rv:.1f} MiB", va="center", color=MUTED, fontsize=8.8)
    ax3.set_yticks(y3)
    ax3.set_yticklabels(cats3, color=TEXT, fontsize=9.5)
    ax3.set_xlim(0, 13.5)

    # ── Panel 4: Streaming Throughput (MiB/s) ──
    ax4 = fig.add_subplot(gs[1, 1])
    style_ax(ax4, "Streaming Throughput", "Higher is better (MiB/s)")
    labels4 = [
        "HTTP chunked (-z zstd)\n20 MiB text",
        "HTTP chunked (raw)\n100 MiB random",
        "HTTP/1.1 stream\n100 MiB random",
        "Local cold (rsync -a)\n100 MiB random",
        "Local cold (bsync -c)\n100 MiB random",
    ]
    vals4 = [
        http["20 MiB text --compress (-z zstd)"]["throughput_mibs"],
        http["100 MiB random --upload-mode chunked (bsync serve)"]["throughput_mibs"],
        http["100 MiB --upload-mode stream (HTTP/1.1 sink)"]["throughput_mibs"],
        100.0 / (big["rsync -a (mtime/size)"]["cold"]["median_ms"] / 1000.0),
        100.0 / (big["bsync run -c (full BLAKE3)"]["cold"]["median_ms"] / 1000.0),
    ]
    colors4 = [BLOOD, BLOOD, BLOOD, RSYNC, BLOOD]
    y4 = np.arange(len(labels4))
    ax4.barh(y4, vals4, height=0.52, color=colors4, zorder=3)
    ax4.set_yticks(y4)
    ax4.set_yticklabels(labels4, color=TEXT, fontsize=9.0)
    ax4.set_xlim(0, max(vals4) * 1.25)
    for idx, (v, col) in enumerate(zip(vals4, colors4)):
        ax4.text(v + 12, idx, f"{v:.0f} MiB/s", va="center", color=TEXT if col == BLOOD else MUTED, fontsize=9.0, fontweight="bold" if col == BLOOD else "normal")

    # Footer
    fig.text(
        0.04,
        0.028,
        "Warm page cache · bsync uses c=8 workers on 2,000-file runs + persisted stat-to-BLAKE3 cache · GNU rsync 3.5.2 is single-threaded and uses xxhash for -c · github.com/speza/bsync",
        color=MUTED,
        fontsize=8.2,
    )

    out_path = Path(sys.argv[2])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=200, facecolor=BG)
    print(f"wrote {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
