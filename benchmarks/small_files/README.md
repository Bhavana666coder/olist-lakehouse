# Advanced Spark Small-File Optimization

## 1. Objective

Investigate how physical Parquet file count affects storage
efficiency, query execution time, scan parallelism, metadata
processing overhead, and runtime stability in Apache Spark
running on Hadoop YARN.

## 2. Experimental Environment

| Component | Configuration |
|---|---|
| Apache Spark | 3.5.1 |
| Apache Hadoop | 3.3.6 |
| Resource manager | YARN |
| Storage | HDFS |
| Deployment | Docker Compose |
| Executors | 2 |
| Executor memory | 1 GB each |
| Executor cores | 1 each |
| Shuffle partitions | 50 |
| Adaptive Query Execution | Disabled |
| Spark UI | Disabled |
| File format | Parquet |
| Compression | Snappy |
| Maximum scan partition bytes | 128 MiB |
| File open cost | 4 MiB |

## 3. Dataset

The experiment uses a synthetically scaled version of the
Olist orders dataset.

- Records per layout: 1,988,820
- Columns: 8
- Physical layouts: 6
- Total physical Parquet files: 361
- Replication factor used for dataset scaling: 20

All six layouts contain the same logical records.

Data correctness was verified through record counts,
schema checks, bidirectional dataset comparisons,
and workload-specific result checksums.

## 4. Experimental Design

Six physical file layouts were created:

- 200 files
- 100 files
- 50 files
- 8 files
- 2 files
- 1 file

Each layout was evaluated using three analytical workloads:

1. Full scan across all eight columns.
2. Column pruning using two selected columns.
3. Aggregation of order status and delivery statistics.

Each configuration was evaluated five times.

Total query executions:

6 layouts x 3 workloads x 5 trials = 90 executions.

## 5. Storage Performance

| Files | Storage (MiB) | Mean file size (MiB) | Storage reduction |
|---:|---:|---:|---:|
| 200 | 207.81 | 1.04 | Baseline |
| 100 | 200.21 | 2.00 | 3.66% |
| 50 | 185.10 | 3.70 | 10.93% |
| 8 | 101.61 | 12.70 | 51.10% |
| 2 | 41.88 | 20.94 | 79.84% |
| 1 | 29.70 | 29.70 | 85.71% |

The single-file layout reduced storage consumption by
85.71% relative to the 200-file baseline.

Storage differences reflect the combined effects of
file count, data distribution, Parquet encoding,
compression, and file-level overhead.

## 6. Dataset Write Performance

| Files | Write time (seconds) |
|---:|---:|
| 200 | 67.1803 |
| 100 | 31.2827 |
| 50 | 20.5352 |
| 8 | 9.8997 |
| 2 | 27.9861 |
| 1 | 27.2362 |

The eight-file layout achieved the fastest observed
dataset preparation time.

Write performance was measured once per layout in a
fixed execution order. These results are descriptive
and do not establish a universal optimal file count.

## 7. Benchmark Sessions

Two YARN sessions were observed.

| Session | Trials | Executions |
|---|---|---:|
| Original | 1 | 18 |
| Post-restart | 2-5 | 72 |
| Total | 1-5 | 90 |

The post-restart session is analyzed separately because
the original session contained several unusually slow
executions.

All valid measurements are retained in the combined
five-trial analysis.

## 8. Post-Restart Mean Query Performance

| Files | Full scan (s) | Column pruning (s) | Aggregation (s) |
|---:|---:|---:|---:|
| 200 | 30.1782 | 20.2790 | 28.1932 |
| 100 | 29.7007 | 16.3347 | 21.9457 |
| 50 | 14.6015 | 15.2731 | 20.5664 |
| 8 | 40.1733 | 13.7897 | 17.3745 |
| 2 | 13.4829 | 12.2336 | 19.8647 |
| 1 | 12.8073 | 11.5608 | 29.7523 |

## 9. Best Post-Restart Configurations

| Workload | Files | Mean reduction | Median reduction | Mean speedup |
|---|---:|---:|---:|---:|
| Full scan | 1 | 57.56% | 38.72% | 2.36x |
| Column pruning | 1 | 42.99% | 45.54% | 1.75x |
| Aggregation | 8 | 38.37% | 32.15% | 1.62x |

## 10. Combined Five-Trial Results

| Workload | Best mean layout | Mean reduction | Best median layout | Median reduction |
|---|---:|---:|---:|---:|
| Full scan | 1 | 56.32% | 1 | 38.67% |
| Column pruning | 100 | 20.18% | 1 | 46.09% |
| Aggregation | 8 | 30.03% | 8 | 30.64% |

Mean and median results differ because execution
times contain substantial variability.

## 11. Scan Parallelism

| Physical files | Observed planned scan partitions |
|---:|---:|
| 200 | 8 |
| 100 | 5 |
| 50 | 3 |
| 8 | 2 |
| 2 | 2 |
| 1 | 2 |

Spark can combine multiple small files into scan
partitions and split suitable files into multiple
input ranges.

Physical file count is therefore not equivalent
to Spark scan partition count.

The single-file layout retained two planned scan
partitions in the observed executions.

This does not independently establish full CPU
utilization.

## 12. Runtime Stability

The post-restart coefficient of variation results
identify different stability characteristics.

| Workload | Most stable layout | CV |
|---|---:|---:|
| Full scan | 50 files | 8.35% |
| Column pruning | 50 files | 5.48% |
| Aggregation | 8 files | 8.19% |

The one-file layout achieved strong scan performance
but exhibited substantially higher aggregation
runtime variability.

## 13. Engineering Recommendations

For the tested dataset and resource configuration:

- One file is a strong candidate for storage efficiency
  and scan-oriented workloads.
- Eight files are a strong candidate for aggregation
  performance.
- Fifty files provide consistent scan performance,
  although storage consumption is substantially higher.
- Two files provide a reasonable general-purpose
  compromise between storage efficiency and query
  performance.

These recommendations are specific to the tested
dataset, workload, and two-executor environment.

Production file sizing should account for dataset
growth, cluster resources, workload patterns,
compression, and partitioning requirements.

## 14. Limitations

- The dataset was synthetically scaled.
- The cluster uses a local Docker-based environment.
- Only five query trials were performed per configuration.
- The original session contains one trial per configuration.
- Cold-cache conditions were not strictly controlled.
- Runtime anomalies have no confirmed root cause.
- Write performance was measured once per layout.
- File count and compression behavior were not isolated.
- Selected-file size is not actual storage bytes read.
- Scan time is accumulated operator time and may exceed
  wall-clock execution time.
- Planned scan partitions do not measure CPU utilization.
- Executor counts were checked before and after queries,
  not continuously throughout execution.
- Independent YARN completion-status verification
  is not available for every recorded application.

## 15. Reproducibility

Dataset preparation:

    src/23_prepare_small_file_benchmark.py

Query benchmark:

    src/24_small_file_query_benchmark.py

Automated execution:

    benchmarks/small_files/run_small_file_benchmarks.sh

Validation:

    benchmarks/small_files/validate_run.py

Statistical analysis:

    benchmarks/small_files/analyze_small_file_results.py

Visualization:

    benchmarks/small_files/plot_small_file_results.py

Structured results are stored in the analysis directory.

Performance visualizations are stored in the figures
directory.

## 16. Visualizations

### Storage Consumption

![Storage Consumption](figures/01_storage_consumption.png)

### Average File Size

![Average File Size](figures/02_average_file_size.png)

### File Size Distribution

![File Size Distribution](figures/03_file_size_distribution.png)

### Storage Reduction

![Storage Reduction](figures/04_storage_reduction.png)

### Write Performance

![Write Performance](figures/05_write_performance.png)

### Mean Execution Time

![Mean Execution Time](figures/06_mean_execution_time.png)

### Median Execution Time

![Median Execution Time](figures/07_median_execution_time.png)

### Runtime Reduction

![Runtime Reduction](figures/08_runtime_reduction.png)

### Speedup Comparison

![Speedup Comparison](figures/09_speedup_comparison.png)

### Runtime Distribution

![Runtime Distribution](figures/10_runtime_distribution.png)

### Runtime Stability

![Runtime Stability](figures/11_runtime_stability.png)

### Input Scan Partitions

![Input Scan Partitions](figures/12_input_scan_partitions.png)

### Scan Time

![Scan Time](figures/13_scan_time_comparison.png)

### Metadata Overhead

![Metadata Overhead](figures/14_metadata_overhead.png)

### Paired Win Rates

![Paired Win Rates](figures/15_paired_win_rates.png)

## 17. Conclusion

The experiment demonstrates that physical file layout
has a measurable relationship with Spark storage
efficiency, scan planning, query performance, and
runtime stability.

The optimal configuration is workload-dependent.

A successful file optimization strategy must balance
storage overhead, available parallelism, query latency,
and performance consistency rather than simply
minimizing the number of physical files.
