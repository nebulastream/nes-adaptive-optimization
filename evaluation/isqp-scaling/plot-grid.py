#!/usr/bin/env python3

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# /// script
# requires-python = ">=3.10"
# dependencies = ["matplotlib", "pandas"]
# ///
"""Plots the results of scaling-grid.sh (N queries x change events per request).

usage: plot-grid.py <scaling-grid-*.csv> [-o <output directory>]

Figures (PDF and PNG next to the CSV):
  grid-heatmap     request time for every (N, events) point; --value amendment --stat mean writes grid-heatmap-amendment-mean
  grid-events      request time over events per request, one line per N
  grid-per-query   placement time per affected query over N (only if the CSV has placement times)
"""

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap, LogNorm  # noqa: E402

TEXT = "#191919"
TEXT_SECONDARY = "#666666"
GRID = "#e5e5e5"
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
SEQUENTIAL = LinearSegmentedColormap.from_list("blue", ["#e8f1fc", "#8dbbf0", "#257de0", "#0d3f78"])

plt.rcParams.update(
    {
        "font.size": 9,
        "text.color": TEXT,
        "axes.labelcolor": TEXT_SECONDARY,
        "axes.edgecolor": GRID,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "xtick.color": TEXT_SECONDARY,
        "ytick.color": TEXT_SECONDARY,
        "axes.grid": True,
        "grid.color": GRID,
        "grid.linewidth": 0.6,
        "legend.frameon": False,
    }
)


def seconds(value: float) -> str:
    return f"{value:.2f}" if value < 1 else f"{value:.1f}" if value < 10 else f"{value:.0f}"


def save(fig, out: Path, stem: str, name: str) -> None:
    fig.tight_layout()
    fig.savefig(out / f"{stem}-{name}.pdf")
    fig.savefig(out / f"{stem}-{name}.png", dpi=200)
    plt.close(fig)


def subtitle(df: pd.DataFrame) -> str:
    first = df.iloc[0]
    placement = "ISQP (incremental)" if first["incremental"] else "holistic"
    return (
        f"{first['mode']} mode, {first['cloud_nodes']} cloud / {first['fog_nodes']} fog / N/2 leaf nodes, "
        f"{placement}, {first['amendment_mode']}, {first['threads']} threads"
    )


HEATMAP_VALUES = {"processing": "request time", "amendment": "amendment time"}


def plot_heatmap(df: pd.DataFrame, out: Path, stem: str, value: str = "processing", stat: str = "median") -> None:
    table = df.pivot_table(index="queries", columns="events", values=f"{value}_s", aggfunc=stat)
    label = HEATMAP_VALUES[value]
    fig, ax = plt.subplots(figsize=(6.4, 0.45 * len(table) + 1.6))
    ax.grid(False)
    masked = np.ma.masked_invalid(table.values)
    norm = LogNorm(vmin=np.nanmin(table.values), vmax=np.nanmax(table.values))
    cmap = SEQUENTIAL.copy()
    cmap.set_bad("#f5f5f5")
    image = ax.imshow(masked, cmap=cmap, norm=norm, aspect="auto", origin="lower")
    for (row, column), cell in np.ndenumerate(table.values):
        if np.isnan(cell):
            ax.text(column, row, "–", ha="center", va="center", color=TEXT_SECONDARY)
            continue
        dark = norm(cell) > 0.55
        ax.text(column, row, seconds(cell), ha="center", va="center", color="white" if dark else TEXT, fontsize=8)
    ax.set_xticks(range(len(table.columns)), table.columns)
    ax.set_yticks(range(len(table.index)), table.index)
    ax.set_xlabel("topology change events per request")
    ax.set_ylabel("queries N (leaf nodes N/2)")
    ax.tick_params(length=0)
    for spine in ax.spines.values():
        spine.set_visible(False)
    bar = fig.colorbar(image, ax=ax, pad=0.02)
    bar.set_label(f"{label} [s], {stat} over runs")
    bar.outline.set_visible(False)
    ax.set_title(label.capitalize() + "\n" + subtitle(df), fontsize=9, loc="left", color=TEXT)
    default = value == "processing" and stat == "median"
    save(fig, out, stem, "grid-heatmap" if default else f"grid-heatmap-{value}-{stat}")


def plot_events(df: pd.DataFrame, out: Path, stem: str) -> None:
    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    for index, (queries, group) in enumerate(df.groupby("queries")):
        stats = group.groupby("events")["processing_s"].median()
        color = SERIES[index % len(SERIES)]
        ax.plot(stats.index, stats.values, color=color, linewidth=2, marker="o", markersize=4, label=f"N={queries}")
        ax.annotate(f"N={queries}", (stats.index[-1], stats.values[-1]), xytext=(6, 0), textcoords="offset points",
                    va="center", fontsize=8, color=TEXT)
    ax.set_xscale("log", base=2)
    ax.set_yscale("log")
    ax.set_xticks(sorted(df["events"].unique()), sorted(df["events"].unique()))
    ax.minorticks_off()
    ax.set_xlabel("topology change events per request")
    ax.set_ylabel("request time [s]")
    handles, labels = ax.get_legend_handles_labels()
    ax.legend(handles[::-1], labels[::-1], fontsize=8, loc="upper left", bbox_to_anchor=(1.08, 1))
    ax.set_title("Request time over events per request\n" + subtitle(df), fontsize=9, loc="left", color=TEXT)
    save(fig, out, stem, "grid-events")


def plot_per_query(df: pd.DataFrame, out: Path, stem: str) -> None:
    if df["placement_us_sum"].isna().all():
        return  # e.g., nes-isqd's isqp-benchmark-scaling does not report placement times
    df = df.assign(per_query_ms=df["placement_us_sum"] / df["affected_queries"].clip(lower=1) / 1000)
    stats = df.groupby("queries")["per_query_ms"].agg(["median", "min", "max"])
    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    ax.fill_between(stats.index, stats["min"], stats["max"], color=SERIES[0], alpha=0.15, linewidth=0)
    ax.plot(stats.index, stats["median"], color=SERIES[0], linewidth=2, marker="o", markersize=5)
    for queries, value in stats["median"].items():
        ax.annotate(f"{value:.0f} ms", (queries, value), xytext=(-4, 8), textcoords="offset points", ha="right",
                    fontsize=8, color=TEXT)
    if len(stats) >= 2:
        slope = np.polyfit(np.log2(stats.index), np.log2(stats["median"]), 1)[0]
        ax.text(0.98, 0.04, f"slope ≈ {slope:.2f}  (time per query ∝ N^{slope:.2f})", transform=ax.transAxes,
                ha="right", fontsize=8, color=TEXT_SECONDARY)
    ax.set_xscale("log", base=2)
    ax.set_yscale("log")
    ax.set_xticks(stats.index, stats.index)
    ax.minorticks_off()
    ax.set_xlabel("queries N (leaf nodes N/2)")
    ax.set_ylabel("placement time per affected query [ms]")
    ax.set_title("Placement time per affected query (median over event counts)\n" + subtitle(df),
                 fontsize=9, loc="left", color=TEXT)
    save(fig, out, stem, "grid-per-query")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("results", type=Path)
    parser.add_argument("-o", "--output", type=Path, default=None, help="output directory (default: next to the CSV)")
    parser.add_argument("--value", choices=HEATMAP_VALUES, default="processing", help="heatmap: processing_us or amendment_us")
    parser.add_argument("--stat", choices=["median", "mean"], default="median", help="heatmap: aggregation over runs")
    arguments = parser.parse_args()
    df = pd.read_csv(arguments.results)
    df = df[df["experiment"] == "batch"].assign(
        processing_s=lambda d: d["processing_us"] / 1e6, amendment_s=lambda d: d["amendment_us"] / 1e6
    )
    out = arguments.output or arguments.results.parent
    out.mkdir(parents=True, exist_ok=True)
    plot_heatmap(df, out, arguments.results.stem, arguments.value, arguments.stat)
    plot_events(df, out, arguments.results.stem)
    plot_per_query(df, out, arguments.results.stem)
    print(f"{arguments.results}: {len(df)} points -> {out}")


if __name__ == "__main__":
    main()
