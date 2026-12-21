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


def load(name):
    return json.loads(
        (ANALYSIS / name).read_text()
    )


raw = load("raw_results.json")
summary = load("summary.json")
comparisons = load("comparisons.json")
scan = load("scan_summary.json")
pairs = load("paired_results.json")

assert len(raw) == 50
assert len(comparisons) == 5
assert len(scan) == 5
assert len(pairs) == 25
assert len({r["application_id"] for r in raw}) == 50

WORKLOADS = [
    "full_scan",
    "high_selectivity",
    "medium_selectivity",
    "low_selectivity",
    "very_low_selectivity",
]

LABELS = [
    "Full scan",
    "High\nselectivity",
    "Medium\nselectivity",
    "Low\nselectivity",
    "Very low\nselectivity",
]

U_COLOR = "#64748b"
P_COLOR = "#2563eb"
GREEN = "#16a34a"
RED = "#dc2626"

x = np.arange(len(WORKLOADS))
width = 0.35

comparisons = [
    next(r for r in comparisons if r["workload"] == w)
    for w in WORKLOADS
]

scan = [
    next(r for r in scan if r["workload"] == w)
    for w in WORKLOADS
]

plt.rcParams.update({
    "font.size": 11,
    "axes.titlesize": 15,
    "axes.labelsize": 11,
    "figure.facecolor": "white",
    "axes.spines.top": False,
    "axes.spines.right": False,
})

generated = []


def save(fig, filename):
    path = FIGURES / filename

    fig.tight_layout()
    fig.savefig(path, dpi=300, bbox_inches="tight")
    plt.close(fig)

    generated.append(path)
    print(f"Generated: {path.name}")


def setup(ax, title, ylabel):
    ax.set_title(title, fontweight="bold", pad=18)
    ax.set_ylabel(ylabel)
    ax.set_xticks(x)
    ax.set_xticklabels(LABELS)
    ax.grid(axis="y", alpha=0.2)
    ax.set_axisbelow(True)


def grouped(
    before,
    after,
    title,
    ylabel,
    filename,
    log_scale=False,
    decimals=2,
):
    fig, ax = plt.subplots(figsize=(12, 6))

    bars_u = ax.bar(
        x - width / 2,
        before,
        width,
        label="Unpartitioned",
        color=U_COLOR,
    )

    bars_p = ax.bar(
        x + width / 2,
        after,
        width,
        label="Partitioned",
        color=P_COLOR,
    )

    setup(ax, title, ylabel)

    if log_scale:
        ax.set_yscale("log")

    ax.bar_label(
        bars_u,
        fmt=f"%.{decimals}f",
        padding=3,
        fontsize=9,
    )

    ax.bar_label(
        bars_p,
        fmt=f"%.{decimals}f",
        padding=3,
        fontsize=9,
    )

    ax.margins(y=0.18)
    ax.legend()

    save(fig, filename)


# ==================================================
# 01. Mean execution time
# ==================================================

grouped(
    [r["unpartitioned_mean_seconds"] for r in comparisons],
    [r["partitioned_mean_seconds"] for r in comparisons],
    "Mean Query Execution Time",
    "Execution time (seconds)",
    "01_mean_execution_time.png",
)


# ==================================================
# 02. Median execution time
# ==================================================

grouped(
    [r["unpartitioned_median_seconds"] for r in comparisons],
    [r["partitioned_median_seconds"] for r in comparisons],
    "Median Query Execution Time",
    "Execution time (seconds)",
    "02_median_execution_time.png",
)


# ==================================================
# 03. Runtime reduction
# ==================================================

fig, ax = plt.subplots(figsize=(12, 6))

mean_reduction = [
    r["mean_runtime_reduction_pct"]
    for r in comparisons
]

median_reduction = [
    r["median_runtime_reduction_pct"]
    for r in comparisons
]

b1 = ax.bar(
    x - width / 2,
    mean_reduction,
    width,
    label="Mean reduction",
    color=U_COLOR,
)

b2 = ax.bar(
    x + width / 2,
    median_reduction,
    width,
    label="Median reduction",
    color=P_COLOR,
)

ax.axhline(0, color="black", linewidth=1)

ax.bar_label(b1, fmt="%.1f%%", padding=3, fontsize=9)
ax.bar_label(b2, fmt="%.1f%%", padding=3, fontsize=9)

setup(
    ax,
    "Partitioning Runtime Reduction",
    "Runtime reduction (%)",
)

ax.margins(y=0.18)
ax.legend()

save(fig, "03_runtime_reduction.png")


# ==================================================
# 04. Speedup comparison
# ==================================================

fig, ax = plt.subplots(figsize=(12, 6))

b1 = ax.bar(
    x - width / 2,
    [r["mean_speedup"] for r in comparisons],
    width,
    label="Mean speedup",
    color=U_COLOR,
)

b2 = ax.bar(
    x + width / 2,
    [r["median_speedup"] for r in comparisons],
    width,
    label="Median speedup",
    color=P_COLOR,
)

ax.axhline(
    1,
    color=RED,
    linestyle="--",
    label="Baseline (1x)",
)

ax.bar_label(b1, fmt="%.2fx", padding=3, fontsize=9)
ax.bar_label(b2, fmt="%.2fx", padding=3, fontsize=9)

setup(ax, "Query Speedup", "Speedup (x)")
ax.margins(y=0.18)
ax.legend()

save(fig, "04_speedup_comparison.png")


# ==================================================
# 05. Selected file sizes
# ==================================================

grouped(
    [
        r["unpartitioned_selected_bytes"] / 1024**2
        for r in scan
    ],
    [
        r["partitioned_selected_bytes"] / 1024**2
        for r in scan
    ],
    "Selected Parquet File Sizes (Log Scale)",
    "Selected file size (MiB)",
    "05_selected_file_sizes.png",
    log_scale=True,
    decimals=3,
)


# ==================================================
# 06. Selected file-size reduction
# ==================================================

fig, ax = plt.subplots(figsize=(12, 6))

values = [
    r["selected_file_reduction_pct"]
    for r in scan
]

bars = ax.bar(x, values, color=GREEN, width=0.6)

ax.bar_label(
    bars,
    fmt="%.2f%%",
    padding=4,
)

setup(
    ax,
    "Selected File-Size Reduction",
    "Reduction (%)",
)

ax.set_ylim(0, 115)

save(fig, "06_selected_file_reduction.png")


# ==================================================
# 07. Scan output rows
# ==================================================

grouped(
    [
        r["unpartitioned_mean_scan_rows"]
        for r in scan
    ],
    [
        r["partitioned_mean_scan_rows"]
        for r in scan
    ],
    "Spark Scan Output Rows (Log Scale)",
    "Rows emitted by scan",
    "07_scan_output_rows.png",
    log_scale=True,
    decimals=0,
)


# ==================================================
# 08. Runtime distribution
# ==================================================

fig, ax = plt.subplots(figsize=(14, 7))

for i, workload in enumerate(WORKLOADS):

    for layout, offset, color in [
        ("unpartitioned", -0.18, U_COLOR),
        ("partitioned", 0.18, P_COLOR),
    ]:

        values = [
            r["execution_time_seconds"]
            for r in raw
            if r["workload"] == workload
            and r["layout"] == layout
        ]

        assert len(values) == 5

        box = ax.boxplot(
            values,
            positions=[i + offset],
            widths=0.28,
            patch_artist=True,
            showfliers=False,
            manage_ticks=False,
        )

        for patch in box["boxes"]:
            patch.set_facecolor(color)
            patch.set_alpha(0.5)

        jitter = np.linspace(-0.07, 0.07, len(values))

        ax.scatter(
            i + offset + jitter,
            values,
            color=color,
            s=28,
            zorder=3,
        )

setup(
    ax,
    "Runtime Distribution Across Five Trials",
    "Execution time (seconds)",
)

from matplotlib.patches import Patch

ax.legend(handles=[
    Patch(color=U_COLOR, label="Unpartitioned"),
    Patch(color=P_COLOR, label="Partitioned"),
])

save(fig, "08_runtime_distribution.png")


# ==================================================
# 09. Metadata overhead
# ==================================================

grouped(
    [
        r["unpartitioned_mean_metadata_time_ms"]
        for r in scan
    ],
    [
        r["partitioned_mean_metadata_time_ms"]
        for r in scan
    ],
    "Mean Spark Metadata Processing Time",
    "Metadata time (milliseconds)",
    "09_metadata_overhead.png",
)


# ==================================================
# 10. Accumulated scan time
# ==================================================

grouped(
    [
        r["unpartitioned_mean_scan_time_ms"] / 1000
        for r in scan
    ],
    [
        r["partitioned_mean_scan_time_ms"] / 1000
        for r in scan
    ],
    "Mean Accumulated Spark Scan Time",
    "Accumulated scan time (seconds)",
    "10_scan_time_comparison.png",
)


# ==================================================
# 11. Paired win rates
# ==================================================

fig, ax = plt.subplots(figsize=(12, 6))

all_rates = []
same_rates = []

for workload in WORKLOADS:

    all_pairs = [
        r for r in pairs
        if r["workload"] == workload
    ]

    same_pairs = [
        r for r in all_pairs
        if r["same_session"]
    ]

    all_wins = sum(
        r["winner"] == "partitioned"
        for r in all_pairs
    )

    same_wins = sum(
        r["winner"] == "partitioned"
        for r in same_pairs
    )

    all_rates.append(
        all_wins / len(all_pairs) * 100
    )

    same_rates.append(
        same_wins / len(same_pairs) * 100
    )

b1 = ax.bar(
    x - width / 2,
    all_rates,
    width,
    label="All pairs (25 total)",
    color=U_COLOR,
)

b2 = ax.bar(
    x + width / 2,
    same_rates,
    width,
    label="Same-session pairs (24 total)",
    color=P_COLOR,
)

ax.bar_label(b1, fmt="%.0f%%", padding=3)
ax.bar_label(b2, fmt="%.0f%%", padding=3)

setup(
    ax,
    "Partitioned Layout Win Rate",
    "Win rate (%)",
)

ax.set_ylim(0, 120)
ax.legend()

save(fig, "11_paired_win_rates.png")


# ==================================================
# 12. Before/after restart comparison
# ==================================================

fig, ax = plt.subplots(figsize=(15, 7))

groups = [
    ("before_restart", "unpartitioned", U_COLOR, ""),
    ("before_restart", "partitioned", P_COLOR, ""),
    ("after_restart", "unpartitioned", U_COLOR, "//"),
    ("after_restart", "partitioned", P_COLOR, "//"),
]

bar_width = 0.19

for i, (session, layout, color, hatch) in enumerate(groups):

    values = []
    counts = []

    for workload in WORKLOADS:

        row = next(
            (
                r for r in summary
                if r["scope"] == session
                and r["layout"] == layout
                and r["workload"] == workload
            ),
            None,
        )

        values.append(
            row["mean_seconds"] if row else np.nan
        )

        counts.append(
            row["trials"] if row else 0
        )

    positions = x + (i - 1.5) * bar_width

    bars = ax.bar(
        positions,
        values,
        bar_width,
        color=color,
        hatch=hatch,
        edgecolor="white",
        label=f"{session.replace('_', ' ').title()} - {layout}",
    )

    ax.bar_label(
        bars,
        labels=[
            f"n={n}" if n else ""
            for n in counts
        ],
        padding=3,
        fontsize=9,
    )

setup(
    ax,
    "Mean Runtime Before and After Cluster Restart",
    "Mean execution time (seconds)",
)

ax.margins(y=0.25)
ax.legend(fontsize=9)

fig.text(
    0.5,
    0.01,
    "Descriptive comparison: unequal sample sizes and uncontrolled system conditions.",
    ha="center",
    fontsize=10,
)

fig.subplots_adjust(bottom=0.16)

save(fig, "12_session_comparison.png")


# ==================================================
# Final validation
# ==================================================

assert len(generated) == 12

for path in generated:
    assert path.exists()
    assert path.stat().st_size > 0

print("\n" + "=" * 65)
print("ALL PARTITION PERFORMANCE GRAPHS GENERATED")
print("=" * 65)

print(f"Validated executions: {len(raw)}")
print(f"Workloads:            {len(WORKLOADS)}")
print(f"Paired comparisons:   {len(pairs)}")
print(f"Generated graphs:     {len(generated)}")
print(f"Output directory:     {FIGURES}")
