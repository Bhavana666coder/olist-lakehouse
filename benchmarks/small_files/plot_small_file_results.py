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

LAYOUTS = [
    "files_200",
    "files_100",
    "files_50",
    "files_8",
    "files_2",
    "files_1",
]

LABELS = ["200", "100", "50", "8", "2", "1"]

WORKLOADS = [
    "full_scan",
    "column_pruning",
    "aggregation",
]

WORKLOAD_LABELS = {
    "full_scan": "Full scan",
    "column_pruning": "Column pruning",
    "aggregation": "Aggregation",
}

COLORS = [
    "#2563EB",
    "#059669",
    "#D97706",
]

GROUP = "post_restart_session"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 11,
    "axes.titlesize": 16,
    "axes.labelsize": 12,
    "figure.figsize": (12, 7),
    "axes.spines.top": False,
    "axes.spines.right": False,
})


def load_json(name):

    return json.loads(
        (ANALYSIS / name).read_text()
    )


raw = load_json("raw_results.json")
summary = load_json("summary.json")
comparisons = load_json("comparisons.json")
scan_summary = load_json("scan_summary.json")
storage = load_json("storage_summary.json")
distribution = load_json("file_distribution.json")
paired = load_json("paired_results.json")


assert len(raw) == 90
assert len(summary) == 54
assert len(comparisons) == 45
assert len(scan_summary) == 54
assert len(storage) == 6
assert len(distribution) == 361
assert len(paired) == 75

assert len({
    row["application_id"]
    for row in raw
}) == 90


storage_lookup = {
    row["layout"]: row
    for row in storage
}

generated = []


def finish(fig, filename):

    fig.tight_layout()

    path = FIGURES / filename

    fig.savefig(
        path,
        dpi=300,
        bbox_inches="tight",
        facecolor="white"
    )

    plt.close(fig)

    generated.append(filename)

    print(f"CREATED: {filename}")


def annotate(ax, bars, decimals=2):

    for bar in bars:

        height = bar.get_height()

        ax.annotate(
            f"{height:.{decimals}f}",
            (
                bar.get_x() + bar.get_width() / 2,
                height
            ),
            xytext=(0, 4 if height >= 0 else -5),
            textcoords="offset points",
            ha="center",
            va="bottom" if height >= 0 else "top",
            fontsize=9
        )


def storage_chart(
    field,
    title,
    ylabel,
    filename,
    decimals=2
):

    values = [
        float(storage_lookup[layout][field])
        for layout in LAYOUTS
    ]

    fig, ax = plt.subplots()

    bars = ax.bar(
        LABELS,
        values,
        color="#2563EB",
        width=0.65
    )

    annotate(ax, bars, decimals)

    ax.set_title(title, fontweight="bold")
    ax.set_xlabel("Physical Parquet files")
    ax.set_ylabel(ylabel)

    ax.grid(
        axis="y",
        alpha=0.2
    )

    ax.margins(y=0.15)

    finish(fig, filename)


def grouped_chart(
    source,
    field,
    title,
    ylabel,
    filename,
    group=GROUP,
    reference=None
):

    lookup = {
        (row["workload"], row["layout"]): row
        for row in source
        if row["session_group"] == group
    }

    x = np.arange(len(LAYOUTS))
    width = 0.24

    fig, ax = plt.subplots(figsize=(14, 8))

    for index, workload in enumerate(WORKLOADS):

        values = [
            float(lookup[(workload, layout)][field])
            for layout in LAYOUTS
        ]

        ax.bar(
            x + (index - 1) * width,
            values,
            width,
            label=WORKLOAD_LABELS[workload],
            color=COLORS[index]
        )

    ax.set_xticks(x)
    ax.set_xticklabels(LABELS)

    ax.set_xlabel("Physical Parquet files")
    ax.set_ylabel(ylabel)

    session_label = (
        "Post-restart session: Trials 2–5"
        if group == "post_restart_session"
        else "Combined sessions: Trials 1–5"
    )

    ax.set_title(
        title + "\n" + session_label,
        fontweight="bold"
    )

    ax.legend()
    ax.grid(axis="y", alpha=0.2)

    if reference is not None:

        ax.axhline(
            reference,
            color="black",
            linestyle="--",
            linewidth=1
        )

    ax.margins(y=0.12)

    finish(fig, filename)


# ==========================================================
# 1. STORAGE CONSUMPTION
# ==========================================================

storage_chart(
    "total_mib",
    "Parquet Storage Consumption",
    "Total storage (MiB)",
    "01_storage_consumption.png"
)


# ==========================================================
# 2. AVERAGE PHYSICAL FILE SIZE
# ==========================================================

storage_chart(
    "mean_file_mib",
    "Average Physical Parquet File Size",
    "Mean file size (MiB)",
    "02_average_file_size.png"
)


# ==========================================================
# 3. FILE SIZE DISTRIBUTION
# ==========================================================

fig, ax = plt.subplots(figsize=(12, 7))

values = [
    [
        float(row["size_mib"])
        for row in distribution
        if row["layout"] == layout
    ]
    for layout in LAYOUTS
]

box = ax.boxplot(
    values,
    patch_artist=True,
    showmeans=True
)

for patch in box["boxes"]:
    patch.set_facecolor("#93C5FD")

ax.set_xticks(range(1, 7))
ax.set_xticklabels(LABELS)

ax.set_title(
    "Physical Parquet File Size Distribution",
    fontweight="bold"
)

ax.set_xlabel("Physical Parquet files")
ax.set_ylabel("Individual file size (MiB)")
ax.grid(axis="y", alpha=0.2)

finish(fig, "03_file_size_distribution.png")


# ==========================================================
# 4. STORAGE REDUCTION
# ==========================================================

storage_chart(
    "storage_reduction_pct",
    "Storage Reduction Relative to 200 Files",
    "Storage reduction (%)",
    "04_storage_reduction.png"
)


# ==========================================================
# 5. WRITE PERFORMANCE
# ==========================================================

storage_chart(
    "write_time_seconds",
    "Dataset Preparation Write Performance\n"
    "Single measurement per layout",
    "Write execution time (seconds)",
    "05_write_performance.png"
)


# ==========================================================
# 6. MEAN QUERY EXECUTION TIME
# ==========================================================

grouped_chart(
    summary,
    "mean_seconds",
    "Mean Query Execution Time",
    "Mean runtime (seconds)",
    "06_mean_execution_time.png"
)


# ==========================================================
# 7. MEDIAN QUERY EXECUTION TIME
# ==========================================================

grouped_chart(
    summary,
    "median_seconds",
    "Median Query Execution Time",
    "Median runtime (seconds)",
    "07_median_execution_time.png"
)


# ==========================================================
# 8. QUERY RUNTIME REDUCTION
# ==========================================================

grouped_chart(
    summary,
    "median_reduction_pct",
    "Median Runtime Reduction vs 200 Files",
    "Runtime reduction (%)",
    "08_runtime_reduction.png",
    reference=0
)


# ==========================================================
# 9. QUERY SPEEDUP
# ==========================================================

grouped_chart(
    summary,
    "mean_speedup",
    "Mean Query Speedup vs 200 Files",
    "Speedup (x)",
    "09_speedup_comparison.png",
    reference=1
)


# ==========================================================
# 10. RUNTIME DISTRIBUTION
# ==========================================================

fig, ax = plt.subplots(figsize=(16, 8))

positions = []
values = []
colors = []
tick_positions = []
tick_labels = []

for index, workload in enumerate(WORKLOADS):

    offset = index * 8

    for layout_index, layout in enumerate(LAYOUTS):

        positions.append(offset + layout_index + 1)

        values.append([
            row["execution_time_seconds"]
            for row in raw
            if row["workload"] == workload
            and row["layout"] == layout
        ])

        colors.append(COLORS[index])

        tick_positions.append(
            offset + layout_index + 1
        )

        tick_labels.append(LABELS[layout_index])

box = ax.boxplot(
    values,
    positions=positions,
    widths=0.65,
    patch_artist=True,
    showmeans=True
)

for patch, color in zip(box["boxes"], colors):

    patch.set_facecolor(color)
    patch.set_alpha(0.65)

ax.set_xticks(tick_positions)
ax.set_xticklabels(tick_labels)

ax.set_yscale("log")

ax.set_xlabel("Physical Parquet files")
ax.set_ylabel("Execution time (seconds, log scale)")

ax.set_title(
    "Query Runtime Distribution Across All Five Trials",
    fontweight="bold"
)

from matplotlib.patches import Patch

ax.legend(
    handles=[
        Patch(
            facecolor=COLORS[i],
            label=WORKLOAD_LABELS[workload]
        )
        for i, workload in enumerate(WORKLOADS)
    ]
)

ax.grid(axis="y", alpha=0.2)

finish(fig, "10_runtime_distribution.png")


# ==========================================================
# 11. RUNTIME STABILITY
# ==========================================================

grouped_chart(
    summary,
    "cv_pct",
    "Runtime Stability: Coefficient of Variation",
    "Coefficient of variation (%)",
    "11_runtime_stability.png"
)


# ==========================================================
# 12. INPUT SCAN PARTITIONS
# ==========================================================

grouped_chart(
    scan_summary,
    "mean_input_scan_partitions",
    "Spark Input Scan Partitions",
    "Mean planned scan partitions",
    "12_input_scan_partitions.png"
)


# ==========================================================
# 13. SCAN TIME
# ==========================================================

grouped_chart(
    scan_summary,
    "median_scan_time_ms",
    "Accumulated Spark Scan Time",
    "Median scan time (milliseconds)",
    "13_scan_time_comparison.png"
)


# ==========================================================
# 14. METADATA OVERHEAD
# ==========================================================

grouped_chart(
    scan_summary,
    "median_metadata_time_ms",
    "Spark File Metadata Processing Time",
    "Median metadata time (milliseconds)",
    "14_metadata_overhead.png"
)


# ==========================================================
# 15. PAIRED WIN RATES
# ==========================================================

fig, ax = plt.subplots(figsize=(13, 7))

x = np.arange(5)
width = 0.24

lookup = {
    (row["workload"], row["layout"]): row
    for row in comparisons
    if row["session_group"] == GROUP
}

for index, workload in enumerate(WORKLOADS):

    values = [
        lookup[(workload, layout)]["win_rate_pct"]
        for layout in LAYOUTS[1:]
    ]

    bars = ax.bar(
        x + (index - 1) * width,
        values,
        width,
        color=COLORS[index],
        label=WORKLOAD_LABELS[workload]
    )

    annotate(ax, bars, decimals=0)

ax.set_xticks(x)
ax.set_xticklabels(LABELS[1:])

ax.set_ylim(0, 115)

ax.set_xlabel("Physical Parquet files")
ax.set_ylabel("Win rate against 200 files (%)")

ax.set_title(
    "Paired Benchmark Win Rates\n"
    "Post-restart session: Four trials per configuration",
    fontweight="bold"
)

ax.legend()
ax.grid(axis="y", alpha=0.2)

finish(fig, "15_paired_win_rates.png")


# ==========================================================
# FINAL VERIFICATION
# ==========================================================

assert len(generated) == 15
assert len(set(generated)) == 15

for filename in generated:

    path = FIGURES / filename

    assert path.exists()
    assert path.stat().st_size > 0

    with path.open("rb") as f:

        assert f.read(8) == b"\x89PNG\r\n\x1a\n"


print("\n" + "=" * 80)
print("ALL SMALL-FILE PERFORMANCE GRAPHS GENERATED")
print("=" * 80)

print("Validated benchmark executions:", len(raw))
print("Physical file layouts:         ", len(LAYOUTS))
print("Analytical workloads:          ", len(WORKLOADS))
print("Physical files profiled:       ", len(distribution))
print("Paired comparisons:            ", len(paired))
print("Generated graphs:              ", len(generated))
print("Image resolution:               300 DPI")
print("PNG format validation:          PASSED")
