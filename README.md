# Brazilian E-Commerce Data Lakehouse

An end-to-end data engineering and distributed analytics
project using Apache Spark, Hadoop YARN, and HDFS, built
on the Brazilian E-Commerce Public Dataset by Olist.

The project integrates data ingestion, transformation,
analytical processing, data quality validation, distributed
performance engineering, and machine learning.

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-E25A1C)
![Hadoop](https://img.shields.io/badge/Apache%20Hadoop-3.3.6-66CCFF)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![HDFS](https://img.shields.io/badge/Storage-HDFS-blue)
![YARN](https://img.shields.io/badge/Resource%20Manager-YARN-orange)

---

## Project Highlights

| Engineering metric | Result |
|---|---:|
| Synthetic records across three scaled datasets | 6,230,640 |
| Validated query benchmark executions | 225 |
| Unique YARN application IDs | 225 |
| Performance optimization categories | 5 |
| Performance visualizations | 48 |
| Spark query mean runtime reduction | 53.54% |
| Maximum skewed partition-size reduction | 86.20% |
| CSV-to-Parquet storage reduction | 75.79% |
| Small-file layout storage reduction | 85.71% |
| Classification models evaluated | 6 |

Performance improvements are relative to experiment-specific
baselines in a local Docker-based Spark and Hadoop environment.

The scaled records are synthetic benchmark records, not
additional real-world transactions.

## 1. Technology Stack

| Layer | Technologies |
|---|---|
| Programming | Python, PySpark, SQL |
| Distributed processing | Apache Spark 3.5.1 |
| Distributed storage | Hadoop HDFS |
| Resource management | Hadoop YARN |
| Infrastructure | Docker, Docker Compose |
| Analytical storage | Apache Parquet, Snappy |
| Machine learning | PySpark MLlib |
| Statistical analysis | Python, NumPy |
| Visualization | Matplotlib |
| Version control | Git, GitHub |

## 2. System Architecture

```text
                  Olist E-Commerce Dataset
                            |
                            v
                     Data Ingestion
                            |
                            v
                     Raw Data Layer
                            |
                            v
              Data Cleaning and Validation
                            |
                            v
                   Cleaned Data Layer
                            |
                +-----------+-----------+
                |                       |
                v                       v
        Curated Data Layer      Synthetic Data Scaling
                |                       |
                v                       v
         Analytical Layer       Spark on Hadoop YARN
                |                       |
                v                       v
        Feature Engineering     Performance Benchmarks
                |                       |
                v                       v
        Machine Learning        Correctness Validation
                                        |
                                        v
                                Statistical Analysis
                                        |
                                        v
                              Performance Visualizations
```

HDFS provides distributed storage, Spark performs data
processing, and YARN manages application resources.

Docker Compose provides a reproducible local development
environment.

## 3. Data Engineering Pipeline

### Raw Layer

Stores ingested source datasets while preserving their
original structure.

### Cleaned Layer

Applies data transformations and prepares structured
datasets for downstream processing.

### Curated Layer

Organizes processed datasets for analytical workloads.

### Analytics Layer

Supports analytical queries and downstream feature
engineering.

### Feature Layer

Prepares customer-level features for repeat-purchase
prediction experiments.

## 4. Dataset Scaling and Data Quality

The original Olist datasets were synthetically expanded
using a replication factor of 20 for performance testing.

| Dataset | Original records | Scaled records |
|---|---:|---:|
| Order items | 112,650 | 2,253,000 |
| Orders | 99,441 | 1,988,820 |
| Customers | 99,441 | 1,988,820 |
| Total | 311,532 | 6,230,640 |

Identifiers were modified consistently to preserve
relationships between scaled datasets.

### Validation

The benchmark data validation includes:

- Expected record counts.
- Duplicate primary-key checks for orders and customers.
- Null primary-key checks.
- Order-item-to-order relationship checks.
- Order-to-customer relationship checks.
- Dataset schema comparisons.
- Workload-specific result checksums.
- Bidirectional dataset equality checks where applicable.

The scaled datasets passed the implemented validation checks.

## 5. Spark Performance Engineering

A reproducible benchmarking framework evaluates distributed
query execution, data distribution, storage efficiency,
and physical file organization.

### Benchmark Environment

| Configuration | Value |
|---|---|
| Spark | 3.5.1 |
| Hadoop | 3.3.6 |
| Resource manager | YARN |
| Storage | HDFS |
| Deployment | Docker Compose |
| YARN memory capacity | 4096 MB |
| YARN virtual cores | 4 |
| Requested Spark executors | 2 |
| Executor memory | 1 GB each |
| Executor cores | 1 each |
| Dynamic allocation | Disabled |

### Experiment Inventory

| Experiment | Executions | Graphs |
|---|---:|---:|
| Spark query optimization | 25 | 5 |
| Data skew optimization | 20 | 7 |
| CSV vs Parquet | 40 | 9 |
| Advanced partition pruning | 50 | 12 |
| Advanced small-file optimization | 90 | 15 |
| Total | 225 | 48 |

All selected query executions are supported by structured
results and experiment-specific validation.

### 5.1 Shuffle, Broadcast Joins and AQE

Evaluates shuffle partition tuning, explicit broadcast
joins, and Adaptive Query Execution.

| Configuration | Mean runtime | Runtime reduction |
|---|---:|---:|
| Baseline | 91.64 s | Baseline |
| Reduced shuffle partitions | 53.04 s | 42.13% |
| Broadcast joins | 44.54 s | 51.40% |
| AQE | 44.06 s | 51.92% |
| Combined optimization | 42.57 s | 53.54% |

The combined configuration achieved approximately
2.15x speedup across the pooled selected measurements.

![Spark Query Optimization](benchmarks/figures/01_execution_time.png)

Physical execution plans confirmed broadcast hash joins,
sort-merge joins, and adaptive shuffle coalescing.

The pooled results span two benchmark phases with
different Spark UI settings.

### 5.2 Data Skew Optimization

Implemented targeted and frequency-based adaptive salting
to improve partition balance.

| Metric | Baseline | Adaptive salting |
|---|---:|---:|
| Largest partition | 834,920 | 115,193 |
| Empty partitions | 28 | 0 |
| Non-empty partitions | 22 | 50 |

Results:

- 86.20% reduction in maximum partition size.
- 82.27% reduction in partition-size standard deviation.

![Data Skew Optimization](benchmarks/skew/figures/01_partition_distribution.png)

Improved partition balance did not consistently translate
into faster end-to-end joins.

This experiment demonstrates the importance of measuring
optimization overhead alongside distribution improvements.

### 5.3 CSV vs Parquet

Compared uncompressed CSV with Snappy-compressed Parquet
using equivalent datasets containing 1,988,820 records.

| Format | Storage |
|---|---:|
| CSV | 419.91 MiB |
| Snappy Parquet | 101.65 MiB |

Results:

- 75.79% lower storage consumption.
- 34.50% lower median column-pruning runtime.
- Parquet won 18 of 20 paired query comparisons.

![Storage Format Comparison](benchmarks/formats/figures/01_storage_comparison.png)

The experiment evaluates storage format and compression
together rather than isolating their individual effects.

### 5.4 Advanced Partition Pruning

Compared partitioned and unpartitioned Parquet layouts
across five filter workloads.

For the low retained-fraction workload:

- 99.46% reduction in selected-file size.
- 31.97% reduction in mean query runtime.
- Partitioned layout won all five paired trials.

![Partition Pruning](benchmarks/partition_pruning/figures/05_selected_file_sizes.png)

Selected-file size represents the logical size of
selected files, not actual storage bytes read.

Partitioning did not improve every workload.

### 5.5 Advanced Small-File Optimization

Evaluated six physical file layouts across three workloads
using five trials per configuration.

| Physical files | Storage |
|---:|---:|
| 200 | 207.81 MiB |
| 100 | 200.21 MiB |
| 50 | 185.10 MiB |
| 8 | 101.61 MiB |
| 2 | 41.88 MiB |
| 1 | 29.70 MiB |

The single-file layout achieved 85.71% lower storage
consumption relative to the 200-file baseline.

![Small-File Storage Optimization](benchmarks/small_files/figures/01_storage_consumption.png)

Best observed mean runtime reductions in the post-restart
session:

| Workload | Best layout | Mean reduction |
|---|---:|---:|
| Full scan | 1 file | 57.56% |
| Column pruning | 1 file | 42.99% |
| Aggregation | 8 files | 38.37% |

The optimal file layout depends on workload characteristics,
available resources, storage requirements, and runtime
stability.

Storage differences reflect file organization, data
distribution, Parquet encoding, and compression.

## 6. Benchmark Methodology and Reproducibility

The benchmarking framework includes:

- Automated benchmark execution.
- Repeated query measurements.
- Workload-specific correctness validation.
- Physical execution plan inspection.
- Mean and median runtime analysis.
- Sample standard deviation.
- Coefficient of variation.
- Runtime reduction and speedup calculations.
- Paired comparisons where applicable.
- Session-aware statistical analysis.
- Structured CSV and JSON results.
- Automated performance visualization.

All valid slow measurements are retained.

Disrupted and incomplete executions are documented
separately from the selected benchmark measurements.

### Benchmark Documentation

- [Complete performance engineering report](benchmarks/results.md)
- [Historical preliminary benchmark report](benchmarks/results_original.md)
- [Small-file optimization report](benchmarks/small_files/README.md)
- [Consolidated project summary](benchmarks/consolidated/project_summary.json)
- [Experiment audit](benchmarks/consolidated/experiment_audit.json)
- [All benchmark results](benchmarks/consolidated/all_benchmark_results.json)

## 7. Repeat-Purchase Prediction

The machine learning component investigates whether
customers are likely to make another purchase using
information about their first-order experience.

### Workflow

1. Feature engineering.
2. Chronological training and testing split.
3. Class imbalance handling using class weights where supported.
4. Classification model training.
5. Model evaluation using multiple metrics.
6. Candidate selection using Precision-Recall AUC.

### Classification Results

| Model | ROC-AUC | PR-AUC | Precision | Recall | F1-score | Accuracy |
|---|---:|---:|---:|---:|---:|---:|
| Logistic Regression | 0.5840 | 0.0356 | 0.0305 | 0.5184 | 0.0575 | 0.5987 |
| Linear SVM | 0.5770 | 0.0368 | 0.0272 | 0.5767 | 0.0520 | 0.5028 |
| Decision Tree | 0.4792 | 0.0220 | 0.0280 | 0.4908 | 0.0530 | 0.5858 |
| Random Forest | 0.5537 | 0.0313 | 0.0285 | 0.3712 | 0.0530 | 0.6866 |
| Gradient-Boosted Trees | 0.5565 | 0.0304 | 0.0290 | 0.4325 | 0.0544 | 0.6449 |
| Naive Bayes | 0.5102 | 0.0242 | 0.0241 | 0.4325 | 0.0457 | 0.5734 |

Linear SVM was selected as a candidate because it achieved
the highest PR-AUC among the evaluated classifiers.

Logistic Regression achieved the highest ROC-AUC and
F1-score, while Random Forest achieved the highest accuracy.

A separate Linear Regression experiment was also performed.
Its regression metrics are not directly comparable with
classification metrics.

### Evaluation Metrics

- ROC-AUC: Ranking performance across classification thresholds.
- PR-AUC: Precision-recall performance for imbalanced datasets.
- Precision: Fraction of predicted positives that are correct.
- Recall: Fraction of actual positives identified.
- F1-score: Harmonic mean of precision and recall.
- Accuracy: Fraction of all predictions that are correct.

### Machine Learning Limitations

The dataset is highly imbalanced.

Low precision and modest PR-AUC indicate limited predictive
performance. The selected model is an experimental candidate,
not a production-ready classifier.

Features describing delivery, reviews, and order status
are available after the first-order experience rather
than strictly at checkout.

Model comparison results are available in:

    results/model_comparison.csv

Model artifacts and evaluation outputs are stored in HDFS
in the configured execution environment.

## 8. Project Structure

```text
olist-lakehouse/
├── docker/
│   ├── docker-compose.yml
│   ├── hadoop.env
│   └── hadoop-config/
├── docs/
├── sql/
├── src/
│   ├── 01_ingest_raw.py
│   ├── 02_clean.py
│   ├── 03_curate.py
│   ├── 04_verify_curated.py
│   ├── 05_analytics.py
│   ├── 07_features.py
│   ├── 08_scale_data.py
│   ├── 08_train.py
│   ├── 09_benchmark.py
│   ├── 09_train_six_models.py
│   ├── 14_profile_skew.py
│   ├── 15_partition_skew.py
│   ├── 16_adaptive_salting.py
│   ├── 17_validate_skew_join.py
│   ├── 18_skew_join_benchmark.py
│   ├── 19_prepare_format_benchmark.py
│   ├── 20_format_query_benchmark.py
│   ├── 21_prepare_partition_benchmark.py
│   ├── 22_partition_query_benchmark.py
│   ├── 23_prepare_small_file_benchmark.py
│   ├── 24_small_file_query_benchmark.py
│   ├── test_yarn_resources.py
│   └── validate_benchmark_data.py
├── benchmarks/
│   ├── analysis/
│   ├── figures/
│   ├── skew/
│   ├── formats/
│   ├── partition_pruning/
│   ├── small_files/
│   ├── consolidated/
│   ├── audit_all_benchmarks.py
│   ├── requirements.txt
│   ├── results_original.md
│   └── results.md
├── results/
└── README.md
```

The tree highlights selected project files rather than
listing every implementation file.

## 9. Getting Started

### Prerequisites

- Linux or a compatible development environment.
- Docker Engine.
- Docker Compose.
- Python 3.
- Olist source datasets for pipeline execution.
- Sufficient local memory and storage.

### Start the Infrastructure

```bash
docker compose -f docker/docker-compose.yml up -d
```

### Verify Container Status

```bash
docker compose -f docker/docker-compose.yml ps
```

### Verify YARN Resources

```bash
docker exec resourcemanager \
bash -lc 'yarn node -list -all -showDetails'
```

### Verify Spark

```bash
docker exec spark-client \
/opt/spark/bin/spark-submit --version
```

### Validate Published Benchmark Artifacts

```bash
python3 benchmarks/audit_all_benchmarks.py
```

The artifact audit validates result counts, unique
application IDs, and PNG file signatures.

### Visualization Environment

```bash
python3 -m venv .venv-benchmarks

source .venv-benchmarks/bin/activate

python -m pip install -r benchmarks/requirements.txt
```

The published structured results support regeneration
of performance visualizations.

Raw execution logs and generated datasets are excluded
from the repository. Re-running benchmark experiments
requires preparing the source datasets and HDFS layouts
in the configured environment.

## 10. Engineering Limitations

- The infrastructure is a local Docker-based Hadoop cluster.
- The scaled dataset contains synthetic records.
- Executor resources are limited.
- Cold-cache conditions were not strictly controlled.
- Some benchmark runtimes exhibit substantial variability.
- Multiple YARN sessions were involved.
- Some configurations differ in Spark UI settings.
- File layout and compression effects were not isolated.
- Actual storage bytes read were not systematically measured.
- Peak memory, CPU utilization, network transfer, and
  spill metrics were not systematically measured.
- Independent YARN completion-status verification is
  incomplete for some recorded applications.
- Monetary infrastructure cost savings were not measured.

The performance results are specific to the tested
environment and workloads.

## 11. Future Improvements

### Data Engineering

- Improve workflow orchestration.
- Expand incremental ingestion and data quality monitoring.
- Improve warehouse modeling and analytical interfaces.
- Extend streaming pipeline reliability.
- Add automated pipeline integration tests.

### Performance Engineering

- Multi-node cluster benchmarking.
- Spark History Server and event-log integration.
- Stage-level shuffle metrics.
- Executor memory and garbage collection profiling.
- Controlled cold-cache and warm-cache experiments.
- Automated performance regression testing.
- Cloud cost-performance evaluation.

### Machine Learning

- Improve feature engineering.
- Compare against simple baseline models.
- Tune classification thresholds.
- Perform systematic hyperparameter optimization.
- Improve precision while retaining useful recall.
- Validate models on additional time periods.
- Review feature availability and potential leakage.

## 12. Dataset Attribution

Brazilian E-Commerce Public Dataset by Olist.

The original dataset is required for reproducing the
data processing pipeline.

Synthetic benchmark records were derived from the
original datasets for performance experiments.

## 13. Repository

Maintained by Bhavana.

The project focuses on distributed data engineering,
analytical processing, reproducible performance
experiments, and evidence-based optimization.
