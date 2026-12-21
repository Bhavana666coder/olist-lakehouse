import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np

BASE = Path(__file__).resolve().parent
ANALYSIS = BASE / "analysis"
FIGURES = BASE / "figures"

FIGURES.mkdir(parents=True, exist_ok=True)

WORKLOADS = [
    "full_scan",
    "column_pruning",
    "filtered",
    "aggregation"
]

LABELS = [
    "Full Scan",
    "Column Pruning",
    "Filtered Query",
    "Aggregation"
]

CSV_COLOR = "#64748b"
PARQUET_COLOR = "#2563eb"
GREEN = "#059669"

plt.rcParams.update({
    "font.size": 11,
    "axes.titlesize": 16,
    "axes.labelsize": 12,
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "axes.spines.top": False,
    "axes.spines.right": False
})


# -------------------------------------------
# 1. Load analysis files
# -------------------------------------------

def read_csv(filename):

    with (ANALYSIS / filename).open() as file:
        return list(csv.DictReader(file))


raw = read_csv("raw_results.csv")
summary = read_csv("summary.csv")
comparisons = read_csv("comparisons.csv")
paired = read_csv("paired_results.csv")

with (ANALYSIS / "storage_metrics.json").open() as file:
    storage = json.load(file)

assert len(raw) == 40
assert len(summary) == 8
assert len(comparisons) == 4
assert len(paired) == 20

assert storage["csv_validation"]["data_equal"]
assert storage["parquet_validation"]["data_equal"]

assert storage["csv_storage"]["data_files"] == 8
assert storage["parquet_storage"]["data_files"] == 8

comparison_map = {
    row["workload"]: row
    for row in comparisons
}

summary_map = {
    (row["workload"], row["format"]): row
    for row in summary
}

assert len(comparison_map) == 4
assert len(summary_map) == 8


# -------------------------------------------
# 2. Helper functions
# -------------------------------------------

def save_figure(fig, filename):

    path = FIGURES / filename

    fig.tight_layout()

    fig.savefig(
        path,
        dpi=300,
        bbox_inches="tight",
        facecolor="white"
    )

    plt.close(fig)

    print(f"Generated: {path.name}")


def annotate_bars(ax, bars, suffix="", decimals=2):

    for bar in bars:

        height = bar.get_height()

        ax.annotate(
            f"{height:.{decimals}f}{suffix}",
            (
                bar.get_x() + bar.get_width() / 2,
                height
            ),
            xytext=(0, 5),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=10
        )


def style_axis(ax):

    ax.grid(
        axis="y",
        linestyle="--",
        alpha=0.25
    )

    ax.set_axisbelow(True)


def get_comparison_values(key):

    return [
        float(comparison_map[w][key])
        for w in WORKLOADS
    ]


# -------------------------------------------
# GRAPH 01: Storage comparison
# -------------------------------------------

csv_size = storage["csv_storage"]["size_mib"]

parquet_size = storage[
    "parquet_storage"
]["size_mib"]

reduction = storage["storage_reduction_pct"]

fig, ax = plt.subplots(figsize=(9, 6))

bars = ax.bar(
    ["CSV (Uncompressed)", "Parquet (Snappy)"],
    [csv_size, parquet_size],
    color=[CSV_COLOR, PARQUET_COLOR],
    width=0.5
)

annotate_bars(ax, bars, " MiB")

ax.set_title(
    f"Storage Efficiency: {reduction:.2f}% Reduction",
    pad=18,
    fontweight="bold"
)

ax.set_ylabel("Logical Storage Size (MiB)")

ax.set_ylim(0, csv_size * 1.22)

ax.text(
    0.98,
    0.95,
    "1,988,820 records\n"
    "8 columns | 8 files per format\n"
    "Identical logical data",
    transform=ax.transAxes,
    ha="right",
    va="top",
    fontsize=10
)

style_axis(ax)

save_figure(
    fig,
    "01_storage_comparison.png"
)


# -------------------------------------------
# GRAPH 02: Write performance
# -------------------------------------------

csv_write = storage["csv_write_seconds"]

parquet_write = storage["parquet_write_seconds"]

write_reduction = (
    (csv_write - parquet_write)
    / csv_write * 100
)

fig, ax = plt.subplots(figsize=(9, 6))

bars = ax.bar(
    ["CSV", "Parquet"],
    [csv_write, parquet_write],
    color=[CSV_COLOR, PARQUET_COLOR],
    width=0.5
)

annotate_bars(ax, bars, "s")

ax.set_title(
    "Dataset Preparation Write Performance",
    pad=18,
    fontweight="bold"
)

ax.set_ylabel("Write Time (seconds)")

ax.set_ylim(
    0,
    max(csv_write, parquet_write) * 1.3
)

ax.text(
    0.5,
    0.94,
    f"{write_reduction:.2f}% lower Parquet write time\n"
    "Single preparation run; fixed execution order",
    transform=ax.transAxes,
    ha="center",
    va="top",
    fontsize=10
)

style_axis(ax)

save_figure(
    fig,
    "02_write_performance.png"
)


# -------------------------------------------
# GRAPH 03: Mean execution time
# -------------------------------------------

x = np.arange(len(WORKLOADS))
width = 0.35

csv_mean = get_comparison_values(
    "csv_mean_seconds"
)

parquet_mean = get_comparison_values(
    "parquet_mean_seconds"
)

fig, ax = plt.subplots(figsize=(11, 6))

bars1 = ax.bar(
    x - width / 2,
    csv_mean,
    width,
    label="CSV",
    color=CSV_COLOR
)

bars2 = ax.bar(
    x + width / 2,
    parquet_mean,
    width,
    label="Parquet",
    color=PARQUET_COLOR
)

annotate_bars(ax, bars1, "s")
annotate_bars(ax, bars2, "s")

ax.set_title(
    "Mean Query Execution Time",
    pad=18,
    fontweight="bold"
)

ax.set_ylabel("Mean Execution Time (seconds)")

ax.set_xticks(x)
ax.set_xticklabels(LABELS)

ax.set_ylim(
    0,
    max(csv_mean + parquet_mean) * 1.25
)

ax.legend()

style_axis(ax)

save_figure(
    fig,
    "03_mean_execution_time.png"
)


# -------------------------------------------
# GRAPH 04: Median execution time
# -------------------------------------------

csv_median = get_comparison_values(
    "csv_median_seconds"
)

parquet_median = get_comparison_values(
    "parquet_median_seconds"
)

fig, ax = plt.subplots(figsize=(11, 6))

bars1 = ax.bar(
    x - width / 2,
    csv_median,
    width,
    label="CSV",
    color=CSV_COLOR
)

bars2 = ax.bar(
    x + width / 2,
    parquet_median,
    width,
    label="Parquet",
    color=PARQUET_COLOR
)

annotate_bars(ax, bars1, "s")
annotate_bars(ax, bars2, "s")

ax.set_title(
    "Median Query Execution Time",
    pad=18,
    fontweight="bold"
)

ax.set_ylabel("Median Execution Time (seconds)")

ax.set_xticks(x)
ax.set_xticklabels(LABELS)

ax.set_ylim(
    0,
    max(csv_median + parquet_median) * 1.3
)

ax.legend()

style_axis(ax)

save_figure(
    fig,
    "04_median_execution_time.png"
)


# -------------------------------------------
# GRAPH 05: Runtime reduction
# -------------------------------------------

mean_reduction = get_comparison_values(
    "mean_runtime_reduction_pct"
)

median_reduction = get_comparison_values(
    "median_runtime_reduction_pct"
)

fig, ax = plt.subplots(figsize=(11, 6))

bars1 = ax.bar(
    x - width / 2,
    mean_reduction,
    width,
    label="Mean Reduction",
    color=PARQUET_COLOR
)

bars2 = ax.bar(
    x + width / 2,
    median_reduction,
    width,
    label="Median Reduction",
    color=GREEN
)

annotate_bars(ax, bars1, "%")
annotate_bars(ax, bars2, "%")

ax.set_title(
    "Parquet Runtime Reduction Relative to CSV",
    pad=18,
    fontweight="bold"
)

ax.set_ylabel("Runtime Reduction (%)")

ax.set_xticks(x)
ax.set_xticklabels(LABELS)

ax.set_ylim(
    min(0, min(mean_reduction + median_reduction)),
    max(mean_reduction + median_reduction) * 1.25
)

ax.axhline(0, color="black", linewidth=0.8)

ax.legend()

style_axis(ax)

save_figure(
    fig,
    "05_runtime_reduction.png"
)


# -------------------------------------------
# GRAPH 06: Speedup comparison
# -------------------------------------------

mean_speedup = get_comparison_values(
    "mean_speedup"
)

median_speedup = get_comparison_values(
    "median_speedup"
)

fig, ax = plt.subplots(figsize=(11, 6))

bars1 = ax.bar(
    x - width / 2,
    mean_speedup,
    width,
    label="Mean Runtime Ratio",
    color=PARQUET_COLOR
)

bars2 = ax.bar(
    x + width / 2,
    median_speedup,
    width,
    label="Median Runtime Ratio",
    color=GREEN
)

annotate_bars(ax, bars1, "x")
annotate_bars(ax, bars2, "x")

ax.axhline(
    1,
    color="#dc2626",
    linestyle="--",
    label="CSV Reference (1x)"
)

ax.set_title(
    "Parquet Query Speedup",
    pad=18,
    fontweight="bold"
)

ax.set_ylabel("CSV Runtime / Parquet Runtime")

ax.set_xticks(x)
ax.set_xticklabels(LABELS)

ax.set_ylim(
    0,
    max(mean_speedup + median_speedup) * 1.25
)

ax.legend()

style_axis(ax)

save_figure(
    fig,
    "06_speedup_comparison.png"
)


# -------------------------------------------
# GRAPH 07: Runtime distribution
# -------------------------------------------

fig, ax = plt.subplots(figsize=(13, 7))

positions = []
tick_labels = []

for i, workload in enumerate(WORKLOADS):

    for j, data_format in enumerate(
        ["csv", "parquet"]
    ):

        times = [
            float(row["execution_time_seconds"])
            for row in raw
            if row["workload"] == workload
            and row["format"] == data_format
        ]

        assert len(times) == 5

        position = i * 3 + j + 1

        color = (
            CSV_COLOR
            if data_format == "csv"
            else PARQUET_COLOR
        )

        box = ax.boxplot(
            times,
            positions=[position],
            widths=0.6,
            patch_artist=True,
            showfliers=False,
            medianprops={
                "color": "black",
                "linewidth": 1.8
            }
        )

        box["boxes"][0].set_facecolor(color)
        box["boxes"][0].set_alpha(0.55)

        offsets = np.linspace(-0.12, 0.12, 5)

        ax.scatter(
            position + offsets,
            times,
            color=color,
            edgecolor="black",
            linewidth=0.5,
            s=35,
            zorder=3
        )

        positions.append(position)

        tick_labels.append(
            f"{LABELS[i]}\n{data_format.upper()}"
        )

ax.set_title(
    "Query Runtime Distribution Across Five Trials",
    pad=18,
    fontweight="bold"
)

ax.set_ylabel("Execution Time (seconds, log scale)")

ax.set_yscale("log")

ax.set_xticks(positions)
ax.set_xticklabels(tick_labels)

style_axis(ax)

save_figure(
    fig,
    "07_runtime_distribution.png"
)


# -------------------------------------------
# GRAPH 08: Runtime stability
# -------------------------------------------

csv_cv = [
    float(
        summary_map[(w, "csv")]["cv_pct"]
    )
    for w in WORKLOADS
]

parquet_cv = [
    float(
        summary_map[(w, "parquet")]["cv_pct"]
    )
    for w in WORKLOADS
]

fig, ax = plt.subplots(figsize=(11, 6))

bars1 = ax.bar(
    x - width / 2,
    csv_cv,
    width,
    label="CSV",
    color=CSV_COLOR
)

bars2 = ax.bar(
    x + width / 2,
    parquet_cv,
    width,
    label="Parquet",
    color=PARQUET_COLOR
)

annotate_bars(ax, bars1, "%")
annotate_bars(ax, bars2, "%")

ax.set_title(
    "Runtime Stability: Lower CV Is Better",
    pad=18,
    fontweight="bold"
)

ax.set_ylabel("Coefficient of Variation (%)")

ax.set_xticks(x)
ax.set_xticklabels(LABELS)

ax.set_ylim(
    0,
    max(csv_cv + parquet_cv) * 1.25
)

ax.legend()

style_axis(ax)

save_figure(
    fig,
    "08_runtime_stability.png"
)


# -------------------------------------------
# GRAPH 09: Paired benchmark win rate
# -------------------------------------------

parquet_wins = [
    int(comparison_map[w]["parquet_wins"])
    for w in WORKLOADS
]

csv_wins = [
    int(comparison_map[w]["csv_wins"])
    for w in WORKLOADS
]

ties = [
    int(comparison_map[w]["ties"])
    for w in WORKLOADS
]

total_parquet_wins = sum(parquet_wins)
total_csv_wins = sum(csv_wins)
total_ties = sum(ties)

assert (
    total_parquet_wins
    + total_csv_wins
    + total_ties
    == 20
)

win_rate = total_parquet_wins / 20 * 100

fig, ax = plt.subplots(figsize=(11, 6))

ax.bar(
    x,
    parquet_wins,
    label="Parquet Wins",
    color=PARQUET_COLOR,
    width=0.55
)

ax.bar(
    x,
    csv_wins,
    bottom=parquet_wins,
    label="CSV Wins",
    color=CSV_COLOR,
    width=0.55
)

ax.bar(
    x,
    ties,
    bottom=np.array(parquet_wins) + np.array(csv_wins),
    label="Ties",
    color="#d1d5db",
    width=0.55
)

for i, count in enumerate(parquet_wins):

    ax.text(
        i,
        count / 2,
        f"{count}/5\n{count / 5 * 100:.0f}%",
        ha="center",
        va="center",
        color="white",
        fontweight="bold"
    )

ax.set_title(
    f"Parquet Won {total_parquet_wins}/20 "
    f"Paired Comparisons ({win_rate:.0f}%)",
    pad=18,
    fontweight="bold"
)

ax.set_ylabel("Number of Benchmark Wins")

ax.set_xticks(x)
ax.set_xticklabels(LABELS)

ax.set_yticks(range(0, 6))
ax.set_ylim(0, 6)

ax.legend()

style_axis(ax)

save_figure(
    fig,
    "09_paired_win_rate.png"
)


print("\n" + "=" * 70)
print("ALL FORMAT PERFORMANCE GRAPHS GENERATED")
print("=" * 70)

print("Validated benchmark executions:", len(raw))
print("Workloads:", len(WORKLOADS))
print("Paired comparisons:", len(paired))
print("Graphs generated: 9")
print("Output directory:", FIGURES)
