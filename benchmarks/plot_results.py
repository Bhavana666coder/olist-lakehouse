import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt


BASE = Path(__file__).resolve().parent

ANALYSIS = BASE / "analysis"
OUTPUT = BASE / "figures"

OUTPUT.mkdir(exist_ok=True)

CONFIGS = [
    "baseline",
    "reduced_shuffle",
    "broadcast",
    "aqe",
    "combined",
]

LABELS = [
    "Baseline",
    "Reduced\nShuffle",
    "Broadcast",
    "AQE",
    "Combined",
]


# ==========================================
# Load benchmark results
# ==========================================

with open(ANALYSIS / "summary.csv") as f:
    summary = list(csv.DictReader(f))

with open(ANALYSIS / "raw_results.csv") as f:
    raw = list(csv.DictReader(f))


def get_summary(phase, config):

    return next(
        row for row in summary
        if row["phase"] == phase
        and row["configuration"] == config
    )


combined = [
    get_summary("combined_phases", config)
    for config in CONFIGS
]


def save_figure(filename):

    plt.tight_layout()

    plt.savefig(
        OUTPUT / filename,
        dpi=300,
        bbox_inches="tight"
    )

    plt.close()

    print("Generated:", filename)


# ==========================================
# Graph 1: Mean execution time
# ==========================================

means = [
    float(row["mean_seconds"])
    for row in combined
]

stddevs = [
    float(row["stddev_seconds"])
    for row in combined
]

plt.figure(figsize=(10, 6))

bars = plt.bar(
    LABELS,
    means,
    yerr=stddevs,
    capsize=5
)

plt.bar_label(
    bars,
    labels=[f"{value:.2f}s" for value in means],
    padding=12
)

plt.title(
    "Spark Query Execution Time\n"
    "Five Selected Trials per Configuration"
)

plt.ylabel("Mean execution time (seconds)")
plt.ylim(0, max(means) * 1.25)
plt.grid(axis="y", alpha=0.25)

plt.figtext(
    0.5, 0.01,
    "Error bars: sample standard deviation. "
    "Original and recovery phases pooled.",
    ha="center",
    fontsize=9
)

plt.subplots_adjust(bottom=0.16)

save_figure("01_execution_time.png")


# ==========================================
# Graph 2: Runtime reduction
# ==========================================

reductions = [
    float(row["runtime_reduction_pct"])
    for row in combined
]

plt.figure(figsize=(10, 6))

bars = plt.bar(LABELS, reductions)

plt.bar_label(
    bars,
    labels=[f"{value:.2f}%" for value in reductions],
    padding=4
)

plt.title(
    "Runtime Reduction Relative to Baseline\n"
    "Combined Experimental Phases"
)

plt.ylabel("Runtime reduction (%)")
plt.ylim(0, 65)
plt.grid(axis="y", alpha=0.25)

save_figure("02_runtime_reduction.png")


# ==========================================
# Graph 3: Speedup
# ==========================================

speedups = [
    float(row["speedup"])
    for row in combined
]

plt.figure(figsize=(10, 6))

bars = plt.bar(LABELS, speedups)

plt.bar_label(
    bars,
    labels=[f"{value:.2f}x" for value in speedups],
    padding=4
)

plt.axhline(
    1,
    linestyle="--",
    label="Baseline speed"
)

plt.title(
    "Spark Query Speedup\n"
    "Combined Experimental Phases"
)

plt.ylabel("Speedup relative to baseline")
plt.ylim(0, 2.6)
plt.legend()
plt.grid(axis="y", alpha=0.25)

save_figure("03_speedup.png")


# ==========================================
# Graph 4: Execution time distribution
# ==========================================

distributions = [
    [
        float(row["execution_time_seconds"])
        for row in raw
        if row["configuration"] == config
    ]
    for config in CONFIGS
]

plt.figure(figsize=(10, 6))

plt.boxplot(distributions)

plt.xticks(
    range(1, len(LABELS) + 1),
    LABELS
)

for index, config in enumerate(CONFIGS, start=1):

    for phase, marker in [
        ("original", "o"),
        ("recovery", "^")
    ]:

        times = [
            float(row["execution_time_seconds"])
            for row in raw
            if row["configuration"] == config
            and row["phase"] == phase
        ]

        plt.scatter(
            [index] * len(times),
            times,
            marker=marker,
            label=phase if index == 1 else None
        )

plt.title(
    "Execution Time Distribution\n"
    "Five Selected Measurements per Configuration"
)

plt.ylabel("Execution time (seconds)")
plt.legend()
plt.grid(axis="y", alpha=0.25)

save_figure("04_execution_distribution.png")


# ==========================================
# Graph 5: Original vs recovery phase
# ==========================================

original = [
    float(
        get_summary("original", config)["mean_seconds"]
    )
    for config in CONFIGS
]

recovery = [
    float(
        get_summary("recovery", config)["mean_seconds"]
    )
    for config in CONFIGS
]

positions = list(range(len(CONFIGS)))
width = 0.35

plt.figure(figsize=(11, 6))

bars1 = plt.bar(
    [x - width / 2 for x in positions],
    original,
    width,
    label="Original: UI enabled (n=3)"
)

bars2 = plt.bar(
    [x + width / 2 for x in positions],
    recovery,
    width,
    label="Recovery: UI disabled (n=2)"
)

plt.bar_label(bars1, fmt="%.1f", padding=3)
plt.bar_label(bars2, fmt="%.1f", padding=3)

plt.xticks(positions, LABELS)

plt.title("Original vs Recovery Benchmark Results")

plt.ylabel("Mean execution time (seconds)")
plt.ylim(0, max(original + recovery) * 1.25)
plt.legend()
plt.grid(axis="y", alpha=0.25)

save_figure("05_phase_comparison.png")


print("\nALL PERFORMANCE GRAPHS GENERATED")
print("Output directory:", OUTPUT)
