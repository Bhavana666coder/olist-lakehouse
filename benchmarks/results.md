# Spark Performance Engineering on Hadoop YARN

## 1. Executive Summary

This project investigates the performance, storage efficiency,
scalability characteristics, and execution behavior of Apache
Spark analytical workloads on Hadoop YARN and HDFS.

Using the Olist e-commerce dataset, a reproducible benchmarking
framework was developed to evaluate five major categories of
distributed data processing optimization.

### Project Highlights

| Metric | Result |
|---|---:|
| Synthetic records across three scaled datasets | 6,230,640 |
| Validated query benchmark executions | 225 |
| Unique YARN application IDs | 225 |
| Optimization experiment categories | 5 |
| Performance visualizations | 48 |
| Maximum observed query tuning mean runtime reduction | 53.54% |
| Maximum skewed partition-size reduction | 86.20% |
| CSV-to-Parquet storage reduction | 75.79% |
| Small-file layout storage reduction | 85.71% |

All selected benchmark executions were subjected to
workload-specific correctness validation.

The experiments demonstrate that Spark performance engineering
requires balancing execution latency, data distribution,
storage layout, parallelism, and workload characteristics.

## 2. Problem Statement

Distributed analytical workloads can experience performance
degradation due to:

- Excessive shuffle operations.
- Inefficient join strategies.
- Uneven data distribution.
- Large volumes of small files.
- Inefficient storage formats.
- Unnecessary data scanning.
- Poorly selected partitioning strategies.

The objective of this project is to evaluate these problems
experimentally and identify appropriate optimization strategies
using repeatable measurements rather than assumptions.

## 3. System Architecture

The benchmarking environment consists of:

    Olist E-commerce Dataset
              |
              v
        Data Cleaning
              |
              v
       Synthetic Scaling
              |
              v
         HDFS Storage
              |
              v
      Spark on Hadoop YARN
              |
              v
       Benchmark Workloads
              |
              v
      Correctness Validation
              |
              v
       Structured JSON Logs
              |
              v
      Statistical Analysis
              |
              v
      Performance Visualizations

### Infrastructure

| Component | Configuration |
|---|---|
| Apache Spark | 3.5.1 |
| Apache Hadoop | 3.3.6 |
| Java | 11 |
| Cluster resource manager | Hadoop YARN |
| Distributed storage | HDFS |
| Deployment | Docker Compose |
| NameNodes | 1 |
| DataNodes | 1 |
| NodeManagers | 1 |
| ResourceManagers | 1 |
| YARN memory capacity | 4096 MB |
| YARN virtual cores | 4 |
| Requested executors | 2 |
| Executor memory | 1 GB each |
| Executor cores | 1 each |
| Dynamic allocation | Disabled |

The infrastructure is a local distributed-system development
environment, not a production multi-node cluster.

## 4. Dataset Engineering

The original Olist datasets were synthetically expanded using
a replication factor of 20.

| Dataset | Original records | Scaled records |
|---|---:|---:|
| Order items | 112,650 | 2,253,000 |
| Orders | 99,441 | 1,988,820 |
| Customers | 99,441 | 1,988,820 |
| Total | 311,532 | 6,230,640 |

Identifiers were modified consistently during replication
to preserve relationships between the scaled datasets.

Validation included:

- Expected record counts.
- Duplicate primary-key detection for orders and customers.
- Null primary-key detection.
- Order-item-to-order relationship validation.
- Order-to-customer relationship validation.

The scaled datasets passed these validation checks.

Synthetic replication increases processing volume but does
not reproduce every characteristic of naturally growing
production data.

## 5. Benchmark Methodology

The project uses repeated executions and structured
performance measurements.

### Experiment Inventory

| Experiment | Executions | Graphs |
|---|---:|---:|
| Spark query optimization | 25 | 5 |
| Data skew optimization | 20 | 7 |
| CSV vs Parquet | 40 | 9 |
| Advanced partition pruning | 50 | 12 |
| Advanced small-file optimization | 90 | 15 |
| Total | 225 | 48 |

### Correctness Validation

Depending on the experiment, validation includes:

- Expected output record counts.
- Result checksums.
- Dataset schema comparisons.
- Bidirectional dataset equality checks.
- Executor registration checks.
- Physical file-count validation.
- Unique application ID validation.
- Benchmark completion markers.

### Statistical Analysis

Performance analysis includes:

- Mean execution time.
- Median execution time.
- Sample standard deviation.
- Minimum and maximum execution time.
- Coefficient of variation.
- Runtime reduction.
- Relative speedup.
- Paired comparisons where applicable.

Runtime anomalies are retained when measurements pass
the established correctness and completion checks.

Disrupted or incomplete executions are documented separately.

## 6. Experiment 1: Spark Query Optimization

### Objective

Evaluate the impact of shuffle partition tuning, broadcast
joins, and Adaptive Query Execution on a multi-table
analytical workload.

### Configurations

| Configuration | Shuffle partitions | Broadcast | AQE |
|---|---:|---|---|
| Baseline | 200 | No | No |
| Reduced shuffle | 50 | No | No |
| Broadcast | 50 | Yes | No |
| AQE | 50 | No | Yes |
| Combined | 50 | Yes | Yes |

The workload joins scaled orders, order items, customers,
products, and sellers, followed by analytical aggregation.

### Combined-Session Results

| Configuration | Mean runtime (s) | Reduction | Speedup |
|---|---:|---:|---:|
| Baseline | 91.6398 | 0.00% | 1.00x |
| Reduced shuffle | 53.0357 | 42.13% | 1.73x |
| Broadcast | 44.5386 | 51.40% | 2.06x |
| AQE | 44.0631 | 51.92% | 2.08x |
| Combined | 42.5725 | 53.54% | 2.15x |

![Query Performance](figures/01_execution_time.png)

### Execution Plan Findings

Physical execution plans confirmed:

- Sort-merge joins in the baseline configurations.
- Broadcast hash joins for smaller dimension tables.
- Broadcast exchanges.
- Adaptive shuffle partition coalescing.
- Final adaptive execution plans.

### Session Considerations

The first three selected rounds used Spark UI enabled.

After a disrupted round involving substantial slowdowns
and a Spark UI initialization failure, the final two
selected rounds were executed with Spark UI disabled.

The combined configuration reduced mean runtime by:

- 54.36% in the original session.
- 52.37% in the recovery session.
- 53.54% across the pooled selected measurements.

The pooled result is descriptive because the sessions
differed in execution conditions.

The root cause of the broader slowdown was not established.

Detailed results:

- [Statistical summary](analysis/summary.csv)
- [Raw structured results](analysis/raw_results.json)
- [Performance figures](figures/)

## 7. Experiment 2: Data Skew Optimization

### Objective

Evaluate how uneven key distributions affect Spark
partition balance and join performance.

The customer-state distribution exhibited significant
skew, with approximately 41.98% of scaled customers
belonging to the largest state category.

### Optimization Strategies

- Baseline hash partitioning.
- Targeted salting for the largest state.
- Frequency-based adaptive salting.
- Broadcast joins.
- Adaptive Query Execution.

### Partition Balance Results

| Configuration | Largest partition | Empty partitions |
|---|---:|---:|
| Baseline | 834,920 | 28 |
| Targeted salting | 257,040 | 24 |
| Adaptive target 40,000 | 125,929 | 15 |
| Adaptive target 20,000 | 171,475 | 9 |
| Adaptive target 10,000 | 115,193 | 0 |

The best observed adaptive salting configuration achieved:

- 86.20% reduction in maximum partition size.
- 82.27% reduction in partition-size standard deviation.
- Increase from 22 to 50 non-empty partitions.

![Partition Distribution](skew/figures/01_partition_distribution.png)

### Join Performance

| Configuration | Pooled mean (s) | Pooled median (s) |
|---|---:|---:|
| Baseline | 13.8232 | 13.4853 |
| AQE | 16.2636 | 13.3761 |
| Salted | 15.6719 | 15.6936 |
| Broadcast | 16.3263 | 8.5120 |

Improved partition balance did not consistently translate
into faster end-to-end join execution.

Salting introduces additional transformations, dimension
expansion, and join-processing overhead.

No AQE skew partition splitting was detected in the
recorded execution plans.

The join experiment uses a small state-level dimension
and should not be generalized to all large-table joins.

Detailed results:

- [Partition statistics](skew/analysis/partition_summary.csv)
- [Join statistics](skew/analysis/summary.csv)
- [Performance figures](skew/figures/)

## 8. Experiment 3: CSV vs Parquet

### Objective

Compare uncompressed CSV and Snappy-compressed Parquet
using logically equivalent datasets.

Both layouts contain 1,988,820 order records and eight
physical data files.

### Storage Results

| Format | Storage (MiB) |
|---|---:|
| CSV | 419.91 |
| Snappy Parquet | 101.65 |

Observed storage reduction: 75.79%.

![Storage Comparison](formats/figures/01_storage_comparison.png)

### Query Performance

| Workload | Mean runtime reduction | Median runtime reduction |
|---|---:|---:|
| Full scan | 10.29% | 7.89% |
| Column pruning | 37.26% | 34.50% |
| Filtered query | 6.79% | 26.99% |
| Aggregation | 71.66% | 30.78% |

Parquet outperformed CSV in 18 of 20 paired comparisons.

Physical execution plans confirmed column selection,
filter pushdown information, and vectorized Parquet scans.

The aggregation mean is influenced by unusually slow
CSV executions, making the median an important
complementary metric.

This experiment compares both storage format and
compression together. Their individual contributions
were not isolated.

Detailed results:

- [Format comparisons](formats/analysis/comparisons.csv)
- [Storage metrics](formats/analysis/storage_metrics.json)
- [Performance figures](formats/figures/)

## 9. Experiment 4: Advanced Partition Pruning

### Objective

Evaluate partitioned and unpartitioned Parquet layouts
across workloads with different filter selectivities.

The dataset contains 1,988,820 orders.

The partitioned layout uses order_status as its
physical partitioning column.

### Experimental Results

| Workload | Mean runtime reduction | Median runtime reduction |
|---|---:|---:|
| Full scan | -9.05% | -11.85% |
| High retained fraction | 1.85% | 47.50% |
| Medium retained fraction | -34.50% | 24.23% |
| Low retained fraction | 31.97% | 32.14% |
| Very low retained fraction | -36.35% | 19.27% |

Negative reductions indicate slower execution.

For the low retained-fraction workload, the partitioned
layout outperformed the unpartitioned layout in all
five paired trials.

### Selected-File Size Reduction

| Workload | Reduction |
|---|---:|
| Full scan | 0.23% |
| High retained fraction | 2.93% |
| Medium retained fraction | 97.89% |
| Low retained fraction | 99.46% |
| Very low retained fraction | 99.98% |

![Selected File Sizes](partition_pruning/figures/05_selected_file_sizes.png)

### Engineering Findings

Partition pruning can dramatically reduce the amount
of physical file data selected for processing.

However, smaller selected-file sizes do not guarantee
proportional runtime improvements.

The partitioned layout contains 64 physical files,
compared with eight in the unpartitioned layout.

Metadata overhead, file organization, scheduling,
and system variability can influence performance.

Selected-file sizes are not measurements of actual
storage bytes read.

Detailed results:

- [Runtime comparisons](partition_pruning/analysis/comparisons.csv)
- [Scan metrics](partition_pruning/analysis/scan_summary.csv)
- [Performance figures](partition_pruning/figures/)

## 10. Experiment 5: Advanced Small-File Optimization

### Objective

Investigate the relationship between physical file count,
storage consumption, scan planning, query performance,
and runtime stability.

Six layouts were created using the same logical dataset.

### Storage Results

| Physical files | Storage (MiB) | Storage reduction |
|---:|---:|---:|
| 200 | 207.81 | Baseline |
| 100 | 200.21 | 3.66% |
| 50 | 185.10 | 10.93% |
| 8 | 101.61 | 51.10% |
| 2 | 41.88 | 79.84% |
| 1 | 29.70 | 85.71% |

![Storage Consumption](small_files/figures/01_storage_consumption.png)

### Best Post-Restart Results

| Workload | Best layout | Mean reduction | Mean speedup |
|---|---:|---:|---:|
| Full scan | 1 file | 57.56% | 2.36x |
| Column pruning | 1 file | 42.99% | 1.75x |
| Aggregation | 8 files | 38.37% | 1.62x |

![Query Performance](small_files/figures/06_mean_execution_time.png)

The post-restart results contain four trials per
configuration. The original session contains one
additional trial per configuration.

All five trials remain available in the combined
statistical analysis.

### Scan Planning

Physical file count and Spark input scan partition
count are different concepts.

Spark can combine small files and split suitable
files into multiple input ranges.

Observed scan partition counts ranged from two
to eight across the tested layouts.

### Engineering Recommendation

The best layout depends on workload characteristics.

One file performed strongly for scan-oriented queries,
while eight files performed best for aggregation.

Two files represent a reasonable general-purpose
candidate for this particular dataset and cluster.

Storage improvements reflect both file organization
and differences in Parquet encoding and compression.

Detailed results:

- [Small-file technical report](small_files/README.md)
- [Statistical summary](small_files/analysis/summary.csv)
- [Storage summary](small_files/analysis/storage_summary.csv)
- [Performance figures](small_files/figures/)

## 11. Consolidated Engineering Findings

| Optimization | Observed result |
|---|---|
| Shuffle tuning, broadcast joins and AQE | 53.54% lower pooled mean runtime |
| Adaptive salting | 86.20% smaller maximum partition |
| Adaptive salting | 82.27% lower partition-size variability |
| Snappy Parquet | 75.79% lower storage consumption |
| Parquet column pruning | 34.50% lower median runtime |
| Partition pruning | 99.46% lower selected-file size for low retained fraction |
| Partition pruning | 31.97% lower mean runtime for low retained fraction |
| Small-file layout optimization | 85.71% lower storage consumption |
| Small-file full scan | 57.56% lower post-restart mean runtime |
| Small-file column pruning | 42.99% lower post-restart mean runtime |
| Small-file aggregation | 38.37% lower post-restart mean runtime |

These improvements were measured against experiment-specific
baselines.

They must not be added together or interpreted as a single
combined production performance improvement.

## 12. Performance Engineering Lessons

### Shuffle Optimization

Shuffle partition counts should reflect workload size,
available parallelism, and scheduling overhead.

### Join Strategy

Broadcast joins can reduce shuffle requirements when
dimension tables are sufficiently small.

### Data Skew

Improved partition balance does not automatically
guarantee faster end-to-end execution.

### Storage Format

Columnar storage can improve storage efficiency and
analytical query performance.

### Partition Pruning

Partitioning is most useful when queries frequently
filter on appropriate partition columns.

### Small-File Optimization

File layout should balance storage efficiency,
metadata overhead, parallelism, and workload behavior.

### Benchmark Reliability

Repeated trials, correctness checks, physical execution
plans, and transparent reporting are essential for
credible performance engineering.

## 13. Reproducibility

The project provides:

- Docker-based Spark and Hadoop configuration.
- Synthetic dataset scaling scripts.
- Dataset correctness validation.
- Benchmark workload implementations.
- Automated benchmark execution scripts.
- Statistical analysis scripts.
- Structured CSV and JSON results.
- Performance visualization scripts.

### Consolidated Artifacts

- [Project summary](consolidated/project_summary.json)
- [Experiment audit](consolidated/experiment_audit.json)
- [All benchmark results](consolidated/all_benchmark_results.json)

The artifact audit can be executed using:

    python3 benchmarks/audit_all_benchmarks.py

The audit verifies expected result counts, unique
application IDs, and PNG file signatures.

Raw execution logs and generated datasets are retained
locally and are not included in the planned GitHub
publication.

Benchmark runners and log-based analysis scripts require
locally generated execution logs.

## 14. Limitations

- The environment is a local Docker-based Hadoop cluster.
- The dataset was synthetically expanded.
- The cluster has limited executor resources.
- Cold-cache conditions were not strictly controlled.
- Some measurements exhibit substantial runtime variability.
- Multiple YARN sessions were involved.
- Some benchmark configurations differ in Spark UI settings.
- Dataset preparation write times were measured once.
- File layout and compression effects were not isolated.
- Selected-file sizes do not represent actual bytes read.
- Planned scan partitions do not measure CPU utilization.
- Accumulated scan time is not wall-clock execution time.
- Executor counts were not monitored continuously.
- Independent YARN completion-status verification is
  incomplete for some recorded applications.
- Peak memory, network transfer, garbage collection,
  and spill metrics were not systematically measured.
- Monetary infrastructure cost savings were not measured.

The findings are specific to the tested environment
and should not be generalized without additional
production-scale validation.

## 15. Future Improvements

- Multi-node Spark cluster benchmarking.
- Spark event-log collection and History Server integration.
- Stage-level shuffle read and write metrics.
- Executor memory and garbage collection profiling.
- Disk spill and memory spill analysis.
- Controlled cold-cache and warm-cache experiments.
- Larger naturally distributed datasets.
- Additional executor and memory configurations.
- Automated performance regression testing.
- Cloud infrastructure cost-performance evaluation.

## 16. Conclusion

This project demonstrates a systematic approach to
distributed data processing performance engineering.

Across 225 validated query benchmark executions,
five optimization categories were evaluated using
reproducible workloads, correctness checks, statistical
analysis, and 48 performance visualizations.

The results show that effective Spark optimization
requires understanding workload characteristics,
execution plans, data distribution, storage formats,
and physical file organization.

The project emphasizes evidence-based engineering
decisions rather than assuming that every optimization
will improve every workload.

## Historical Results

The earlier single-run benchmark report is preserved
for historical reference:

[Original benchmark report](results_original.md)

The historical timings are not directly comparable
with the newer repeated benchmark measurements.
