import csv
import json
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from matplotlib.ticker import StrMethodFormatter


BASE_DIR = Path(__file__).resolve().parent
ANALYSIS_DIR = BASE_DIR / "analysis"
FIGURES_DIR = BASE_DIR / "figures"

FIGURES_DIR.mkdir(parents=True, exist_ok=True)

PARTITION_MODES = [
    "baseline",
    "sp_only_16",
    "adaptive_40000",
    "adaptive_20000",
    "adaptive_10000"
]

PARTITION_LABELS = [
    "Baseline",
    "SP-only\n16 buckets",
    "Adaptive\n40K",
    "Adaptive\n20K",
    "Adaptive\n10K"
]

JOIN_MODES = [
    "baseline",
    "aqe",
    "salted",
    "broadcast"
]

JOIN_LABELS = [
    "Baseline",
    "AQE",
    "Adaptive\nsalting",
    "Broadcast"
]


def load_csv(filename):

    with (ANALYSIS_DIR / filename).open() as file:
        return list(csv.DictReader(file))


def save_figure(fig, filename):

    path = FIGURES_DIR / filename

    fig.tight_layout()

    fig.savefig(
        path,
        dpi=300,
        bbox_inches="tight"
    )

    plt.close(fig)

    print(f"CREATED: {path.name}")


def add_labels(ax, bars, decimals=0):

    for bar in bars:

        height = bar.get_height()

        ax.annotate(
            f"{height:,.{decimals}f}",
            (
                bar.get_x() + bar.get_width() / 2,
                height
            ),
            xytext=(0, 5),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=9
        )


def validate_partition_counts(records, summaries):

    assert len(records) == 5

    assert {
        r["configuration"] for r in records
    } == set(PARTITION_MODES)

    summary_map = {
        r["configuration"]: r
        for r in summaries
    }

    for record in records:

        mode = record["configuration"]
        counts = record["counts"]

        assert len(counts) == 50, mode

        ids = [p[0] for p in counts]
        sizes = [p[1] for p in counts]

        assert sorted(ids) == list(range(50)), mode

        assert all(
            isinstance(size, int) and size >= 0
            for size in sizes
        ), mode

        assert sum(sizes) == 1988820, mode

        summary = summary_map[mode]

        assert max(sizes) == int(
            summary["max_partition_size"]
        ), mode

        assert min(sizes) == int(
            summary["min_partition_size"]
        ), mode

        assert sizes.count(0) == int(
            summary["empty_partitions"]
        ), mode

        assert abs(
            statistics.pstdev(sizes)
            - float(summary["stddev_partition_size"])
        ) < 0.01, mode

        print(
            f"VALIDATED PARTITIONS: {mode} "
            f"| records={sum(sizes):,}"
        )


def plot_partition_distribution(records):

    lookup = {
        r["configuration"]: r["counts"]
        for r in records
    }

    baseline = dict(lookup["baseline"])
    adaptive = dict(lookup["adaptive_10000"])

    ids = list(range(50))

    fig, ax = plt.subplots(figsize=(14, 7))

    width = 0.4

    ax.bar(
        [i - width / 2 for i in ids],
        [baseline[i] for i in ids],
        width=width,
        label="Baseline"
    )

    ax.bar(
        [i + width / 2 for i in ids],
        [adaptive[i] for i in ids],
        width=width,
        label="Adaptive salting (10K)"
    )

    ax.axhline(
        1988820 / 50,
        linestyle="--",
        label="Ideal mean: 39,776 records"
    )

    ax.set_title(
        "Partition Distribution Before and After Adaptive Salting"
    )

    ax.set_xlabel("Partition ID")
    ax.set_ylabel("Customer records")

    ax.set_xticks(range(0, 50, 2))

    ax.yaxis.set_major_formatter(
        StrMethodFormatter("{x:,.0f}")
    )

    ax.legend()
    ax.grid(axis="y", alpha=0.25)

    save_figure(
        fig,
        "01_partition_distribution.png"
    )


def plot_max_partition_size(summaries):

    lookup = {
        r["configuration"]: r
        for r in summaries
    }

    values = [
        int(lookup[m]["max_partition_size"])
        for m in PARTITION_MODES
    ]

    reduction = (
        (values[0] - values[-1])
        / values[0] * 100
    )

    fig, ax = plt.subplots(figsize=(11, 6))

    bars = ax.bar(
        PARTITION_LABELS,
        values
    )

    add_labels(ax, bars)

    ax.set_title(
        "Maximum Partition Size by Salting Strategy\n"
        f"Best observed reduction: {reduction:.2f}%"
    )

    ax.set_ylabel("Records in largest partition")

    ax.set_ylim(0, max(values) * 1.18)

    ax.yaxis.set_major_formatter(
        StrMethodFormatter("{x:,.0f}")
    )

    ax.grid(axis="y", alpha=0.25)

    save_figure(
        fig,
        "02_max_partition_size.png"
    )


def plot_partition_variability(summaries):

    lookup = {
        r["configuration"]: r
        for r in summaries
    }

    values = [
        float(lookup[m]["stddev_partition_size"])
        for m in PARTITION_MODES
    ]

    reduction = (
        (values[0] - values[-1])
        / values[0] * 100
    )

    fig, ax = plt.subplots(figsize=(11, 6))

    bars = ax.bar(
        PARTITION_LABELS,
        values
    )

    add_labels(ax, bars)

    ax.set_title(
        "Partition Size Variability\n"
        f"Standard deviation reduction: {reduction:.2f}%"
    )

    ax.set_ylabel(
        "Population standard deviation (records)"
    )

    ax.set_ylim(0, max(values) * 1.18)

    ax.yaxis.set_major_formatter(
        StrMethodFormatter("{x:,.0f}")
    )

    ax.grid(axis="y", alpha=0.25)

    save_figure(
        fig,
        "03_partition_variability.png"
    )


def plot_empty_partitions(summaries):

    lookup = {
        r["configuration"]: r
        for r in summaries
    }

    non_empty = [
        int(lookup[m]["non_empty_partitions"])
        for m in PARTITION_MODES
    ]

    empty = [
        int(lookup[m]["empty_partitions"])
        for m in PARTITION_MODES
    ]

    fig, ax = plt.subplots(figsize=(11, 6))

    ax.bar(
        PARTITION_LABELS,
        non_empty,
        label="Non-empty partitions"
    )

    ax.bar(
        PARTITION_LABELS,
        empty,
        bottom=non_empty,
        label="Empty partitions"
    )

    for i in range(len(PARTITION_MODES)):

        utilization = non_empty[i] / 50 * 100

        ax.text(
            i,
            non_empty[i] / 2,
            f"{non_empty[i]}/50\n"
            f"{utilization:.0f}% non-empty",
            ha="center",
            va="center",
            fontsize=10
        )

        if empty[i] > 0:

            ax.text(
                i,
                non_empty[i] + empty[i] / 2,
                str(empty[i]),
                ha="center",
                va="center"
            )

    ax.set_title(
        "Empty and Non-Empty Shuffle Partitions"
    )

    ax.set_ylabel("Number of partitions")
    ax.set_ylim(0, 58)
    ax.legend(loc="upper center")

    save_figure(
        fig,
        "04_empty_partitions.png"
    )


def plot_join_execution_time(summaries):

    lookup = {
        r["configuration"]: r
        for r in summaries
        if r["session"] == "combined_sessions"
    }

    means = [
        float(lookup[m]["mean_seconds"])
        for m in JOIN_MODES
    ]

    medians = [
        float(lookup[m]["median_seconds"])
        for m in JOIN_MODES
    ]

    positions = list(range(len(JOIN_MODES)))
    width = 0.35

    fig, ax = plt.subplots(figsize=(11, 6))

    mean_bars = ax.bar(
        [p - width / 2 for p in positions],
        means,
        width=width,
        label="Mean runtime"
    )

    median_bars = ax.bar(
        [p + width / 2 for p in positions],
        medians,
        width=width,
        label="Median runtime"
    )

    add_labels(ax, mean_bars, decimals=2)
    add_labels(ax, median_bars, decimals=2)

    ax.set_xticks(positions)
    ax.set_xticklabels(JOIN_LABELS)

    ax.set_title(
        "Skew Join Execution Time\n"
        "Five trials per strategy, pooled across two sessions"
    )

    ax.set_ylabel("Execution time (seconds)")
    ax.set_ylim(0, max(means + medians) * 1.3)

    ax.legend()
    ax.grid(axis="y", alpha=0.25)

    save_figure(
        fig,
        "05_join_execution_time.png"
    )


def plot_join_runtime_distribution(records):

    times = [
        [
            float(r["execution_time_seconds"])
            for r in records
            if r["mode"] == mode
        ]
        for mode in JOIN_MODES
    ]

    fig, ax = plt.subplots(figsize=(11, 7))

    ax.boxplot(
        times,
        tick_labels=JOIN_LABELS,
        showmeans=True,
        showfliers=False
    )

    for i, mode in enumerate(JOIN_MODES, start=1):

        original = [
            float(r["execution_time_seconds"])
            for r in records
            if r["mode"] == mode
            and r["session"] == "original"
        ]

        restarted = [
            float(r["execution_time_seconds"])
            for r in records
            if r["mode"] == mode
            and r["session"] == "post_restart"
        ]

        ax.scatter(
            [i - 0.08] * len(original),
            original,
            marker="o",
            label="Original session" if i == 1 else None,
            zorder=3
        )

        ax.scatter(
            [i + 0.08] * len(restarted),
            restarted,
            marker="s",
            label="Post-restart session" if i == 1 else None,
            zorder=3
        )

    ax.set_title(
        "Skew Join Runtime Distribution\n"
        "All five measured trials retained per strategy"
    )

    ax.set_ylabel("Execution time (seconds)")
    ax.legend()
    ax.grid(axis="y", alpha=0.25)

    save_figure(
        fig,
        "06_join_runtime_distribution.png"
    )


def plot_session_comparison(summaries):

    lookup = {
        (r["session"], r["configuration"]): r
        for r in summaries
    }

    original = [
        float(
            lookup[("original", m)]["mean_seconds"]
        )
        for m in JOIN_MODES
    ]

    restarted = [
        float(
            lookup[("post_restart", m)]["mean_seconds"]
        )
        for m in JOIN_MODES
    ]

    positions = list(range(len(JOIN_MODES)))
    width = 0.35

    fig, ax = plt.subplots(figsize=(11, 6))

    bars1 = ax.bar(
        [p - width / 2 for p in positions],
        original,
        width=width,
        label="Original session (3 trials)"
    )

    bars2 = ax.bar(
        [p + width / 2 for p in positions],
        restarted,
        width=width,
        label="Post-restart session (2 trials)"
    )

    add_labels(ax, bars1, decimals=2)
    add_labels(ax, bars2, decimals=2)

    ax.set_xticks(positions)
    ax.set_xticklabels(JOIN_LABELS)

    ax.set_title(
        "Join Performance Across Benchmark Sessions"
    )

    ax.set_ylabel("Mean execution time (seconds)")

    ax.set_ylim(
        0,
        max(original + restarted) * 1.25
    )

    ax.legend()
    ax.grid(axis="y", alpha=0.25)

    save_figure(
        fig,
        "07_session_comparison.png"
    )


def main():

    print("=" * 70)
    print("OLIST SKEW PERFORMANCE VISUALIZATION")
    print("=" * 70)

    partition_summaries = load_csv(
        "partition_summary.csv"
    )

    join_summaries = load_csv(
        "summary.csv"
    )

    join_records = load_csv(
        "raw_results.csv"
    )

    partition_records = json.loads(
        (ANALYSIS_DIR / "partition_counts.json").read_text()
    )

    assert len(partition_summaries) == 5
    assert len(join_summaries) == 12
    assert len(join_records) == 20

    validate_partition_counts(
        partition_records,
        partition_summaries
    )

    print("\nGENERATING FIGURES\n")

    plot_partition_distribution(
        partition_records
    )

    plot_max_partition_size(
        partition_summaries
    )

    plot_partition_variability(
        partition_summaries
    )

    plot_empty_partitions(
        partition_summaries
    )

    plot_join_execution_time(
        join_summaries
    )

    plot_join_runtime_distribution(
        join_records
    )

    plot_session_comparison(
        join_summaries
    )

    print("\n" + "=" * 70)
    print("ALL SEVEN SKEW PERFORMANCE GRAPHS GENERATED")
    print("=" * 70)


if __name__ == "__main__":
    main()
