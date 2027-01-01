# PySpark Mastery Roadmap — Complete Apache Spark Curriculum & 68 Jupyter Notebooks

[![GitHub stars](https://img.shields.io/github/stars/Balasubramanian-pg/Spark?style=social)](https://github.com/Balasubramanian-pg/Spark/stargazers)
[![GitHub forks](https://img.shields.io/github/forks/Balasubramanian-pg/Spark?style=social)](https://github.com/Balasubramanian-pg/Spark/network/members)
[![Last Commit](https://img.shields.io/github/last-commit/Balasubramanian-pg/Spark)](https://github.com/Balasubramanian-pg/Spark/commits/main)
[![Jupyter Notebooks](https://img.shields.io/badge/notebooks-68%20(54%20lessons%20%2B%2013%20projects%20%2B%201%20assessment)-blue)](#repository-structure)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](https://github.com/Balasubramanian-pg/Spark/pulls)

> **PySpark Mastery Roadmap** is a free, open-source distributed data engineering curriculum for **Apache Spark** containing **68 Jupyter notebooks** (**54 structured lesson notebooks** across 10 levels, **13 end-to-end project notebooks** from Beginner to Expert, and **1 assessment notebook**). It covers **PySpark Architecture, DataFrame & Spark SQL APIs, UDFs & Pandas UDFs, Performance Optimization (AQE, skew, shuffles, broadcast joins), Structured Streaming, MLlib, Production Engineering, Delta Lake / Apache Iceberg / Hudi, AWS/Azure/GCP, and Lakehouse & MLOps specializations**.

If this repository helps you master Apache Spark, PySpark performance tuning, or data engineering interviews, please consider giving it a ⭐ **Star** so more learners can discover it.

---

## Quick Navigation

- [Prerequisites](#prerequisites)
- [Repository Structure](#repository-structure)
- [Learning Path by Role](#learning-path-by-role)
- [Complete Curriculum & Notebook Index](#complete-curriculum--notebook-index)
  - [Level 1: Foundations & Architecture](#level-1-foundations--architecture)
  - [Level 2: DataFrame API Proficiency](#level-2-dataframe-api-proficiency)
  - [Level 3: Advanced Transformations & UDFs](#level-3-advanced-transformations--udfs)
  - [Level 4: Performance Optimization](#level-4-performance-optimization)
  - [Level 5: Structured Streaming](#level-5-structured-streaming)
  - [Level 6: Machine Learning with MLlib](#level-6-machine-learning-with-mllib)
  - [Level 7: Production Engineering](#level-7-production-engineering)
  - [Level 8: Ecosystem Integration](#level-8-ecosystem-integration)
  - [Level 9: Advanced Topics](#level-9-advanced-topics)
  - [Level 10: Specializations](#level-10-specializations)
- [Project Portfolio](#project-portfolio)
- [Assessment Milestones](#assessment-milestones)
- [Learning Resources](#learning-resources)
- [Common Pitfalls & Anti-patterns](#common-pitfalls--anti-patterns)
- [Career Pathways](#career-pathways)
- [Frequently Asked Questions (FAQ)](#frequently-asked-questions-faq)
- [How to Cite This Repository](#how-to-cite-this-repository)
- [Contributing](#contributing)

---

## Prerequisites

- Python 3.8+ (type hints, decorators, context managers)
- SQL proficiency (window functions, CTEs, query optimization)
- Linux command line familiarity
- Basic understanding of JVM concepts (helpful but not required)

> *This roadmap represents roughly 12–24 months of dedicated learning for someone with programming experience. Adjust pace based on prior knowledge and available time. Depth matters more than breadth—master each level before advancing.*

---

## Repository Structure

| Module | Notebooks | What You Will Learn |
| :--- | :---: | :--- |
| [**`01_foundations/`**](./01_foundations) | 4 | Local/cluster setup, distributed computing fundamentals, Spark driver/executor architecture, cluster managers (YARN, K8s, Standalone), and RDDs vs. DataFrames vs. Datasets. |
| [**`02_dataframe_api/`**](./02_dataframe_api) | 8 | File formats (CSV, JSON, Parquet, Avro, ORC, Delta), JDBC & cloud storage, schemas (`StructType`), transformations, aggregations, joins, window functions, and Spark SQL views. |
| [**`03_advanced_transformations/`**](./03_advanced_transformations) | 4 | Complex nested types (structs, arrays, maps), date/time & timezone handling, string/regex operations, Python UDFs, and vectorized Pandas UDFs (Arrow). |
| [**`04_performance/`**](./04_performance) | 7 | Execution plans (`df.explain()`), partitioning, data skew & AQE, shuffle optimization, broadcast joins, caching/persistence, memory & GC tuning, and key Spark configs. |
| [**`05_streaming/`**](./05_streaming) | 5 | Structured Streaming fundamentals, Kafka/file/socket/rate sources, stateful operations & session/sliding windows, watermarking, sinks, checkpointing, and failure recovery. |
| [**`06_mllib/`**](./06_mllib) | 5 | Distributed feature engineering (`VectorAssembler`, indexers/encoders), ML pipelines & hyperparameter tuning, classification, regression, clustering, ALS recommendations, and evaluation. |
| [**`07_production/`**](./07_production) | 5 | Error handling & resilience (DLQs, retries), logging & Spark UI interpretation, unit/integration testing, code organization, Docker/Kubernetes deployment, and `spark-submit`. |
| [**`08_ecosystem/`**](./08_ecosystem) | 6 | Delta Lake, Apache Iceberg, Apache Hudi, catalogs (Hive, Glue, Unity Catalog), orchestration (Airflow, Prefect, Dagster), and AWS/Azure/GCP cloud platforms. |
| [**`09_advanced_topics/`**](./09_advanced_topics) | 6 | GraphFrames processing, NLP at scale, custom data sources & Catalyst extensions, Lambda/Kappa real-time architectures, Kerberos/TLS security, and Py4J/JVM interop. |
| [**`10_specializations/`**](./10_specializations) | 4 | Medallion lakehouse architecture, MLOps with Spark (feature stores, drift detection), financial services time-series/risk patterns, and IoT streaming pipelines. |
| [**`projects/`**](./projects) | 13 | Hands-on portfolio notebooks across 4 tiers: Beginner (3), Intermediate (3), Advanced (4), and Expert (3). |
| [**`docs/`**](./docs) | 1 | [Assessment Milestones](./docs/assessments.ipynb) notebook plus companion documentation files. |

**Total:** **68 Jupyter notebooks** (54 curriculum lessons + 13 portfolio projects + 1 assessment checklist), plus Markdown reference files. Deep-dive worked examples are marked with **⭐** below; remaining notebooks are structured starter outlines ready for hands-on completion and community PRs.

---

## Learning Path by Role

| Target Role | Focus & Key Skills | Recommended Path |
| :--- | :--- | :--- |
| **Data Engineer** | ETL pipelines, data modeling, Delta Lake, orchestration, cloud platforms | [`01_foundations/`](./01_foundations) → [`02_dataframe_api/`](./02_dataframe_api) → [`04_performance/`](./04_performance) → [`08_ecosystem/`](./08_ecosystem) → [`projects/beginner/`](./projects/beginner) & [`projects/advanced/01_delta_lake_implementation.ipynb`](./projects/advanced/01_delta_lake_implementation.ipynb) |
| **ML Engineer** | Feature engineering, model training, feature stores, model deployment | [`01_foundations/`](./01_foundations) → [`02_dataframe_api/`](./02_dataframe_api) → [`03_advanced_transformations/04_udfs_pandas_udfs.ipynb`](./03_advanced_transformations/04_udfs_pandas_udfs.ipynb) → [`06_mllib/`](./06_mllib) → [`10_specializations/02_mlops.ipynb`](./10_specializations/02_mlops.ipynb) |
| **Platform Engineer** | Cluster management, optimization, Kubernetes, monitoring, capacity planning | [`01_foundations/03_spark_architecture.ipynb`](./01_foundations/03_spark_architecture.ipynb) → [`04_performance/`](./04_performance) → [`07_production/`](./07_production) → [`09_advanced_topics/05_security.ipynb`](./09_advanced_topics/05_security.ipynb) → [`projects/advanced/03_multi_cloud_data_platform.ipynb`](./projects/advanced/03_multi_cloud_data_platform.ipynb) |
| **Solutions Architect** | System design, multi-cloud, cost optimization, governance | [`01_foundations/`](./01_foundations) → [`05_streaming/`](./05_streaming) → [`08_ecosystem/`](./08_ecosystem) → [`09_advanced_topics/04_realtime_architectures.ipynb`](./09_advanced_topics/04_realtime_architectures.ipynb) → [`10_specializations/`](./10_specializations) |

---

## Complete Curriculum & Notebook Index

### Level 1: Foundations & Architecture

Directory: [`01_foundations/`](./01_foundations) (4 notebooks)

- [01. Environment Setup](./01_foundations/01_environment_setup.ipynb) — Local mode vs cluster mode, installing PySpark via pip vs conda, configuring `SPARK_HOME` and environment variables, Jupyter integration (`findspark`, `pyspark.sql.SparkSession`).
- [02. Distributed Computing Fundamentals](./01_foundations/02_distributed_computing.ipynb) — MapReduce paradigm and its limitations, in-memory computing advantages, fault tolerance mechanisms (lineage, checkpoints), data locality and network overhead.
- [03. Spark Architecture Deep Dive](./01_foundations/03_spark_architecture.ipynb) — Driver program lifecycle, executor processes and task scheduling, cluster managers comparison (Standalone mode, Apache YARN, Kubernetes native support, Mesos legacy), block manager and shuffle service.
- [04. Introduction to Apache Spark: RDDs, DataFrames & Datasets](./01_foundations/04_rdd_dataframe_dataset.ipynb) ⭐ *(deep-dive)* — **RDDs** (low-level API, when they still matter), **DataFrames** (Catalyst optimizer, Tungsten execution engine), **Datasets** (type-safe operations, Scala/Java focus), understanding the transition from RDD to DataFrame API.

### Level 2: DataFrame API Proficiency

Directory: [`02_dataframe_api/`](./02_dataframe_api) (8 notebooks)

- [01. File Formats Deep Dive](./02_dataframe_api/01_file_formats.ipynb) — CSV (headers, schemas, malformed records), JSON (nested structures, multi-line JSON), Parquet (columnar storage, predicate pushdown, compression codecs), Avro (schema evolution, binary format), ORC (Hive integration), Delta Lake (ACID transactions, time travel).
- [02. JDBC & Cloud Storage Integration](./02_dataframe_api/02_jdbc_cloud_storage.ipynb) — Reading from databases (JDBC connectors, partitioning strategies) and cloud storage integration (S3, ADLS, GCS).
- [03. Schema Management](./02_dataframe_api/03_schema_management.ipynb) — Inferring vs defining schemas explicitly, `StructType`, `StructField`, `ArrayType`, `MapType`, schema evolution challenges, handling null values and type coercion.
- [04. Working with Spark DataFrames: Transformations & Actions](./02_dataframe_api/04_transformations.ipynb) ⭐ *(deep-dive)* — Column-wise operations (`withColumn`, `select`, `drop`, `pyspark.sql.functions`, expression syntax vs function calls) and row-wise operations (filtering conditions, sampling strategies).
- [05. Aggregations](./02_dataframe_api/05_aggregations.ipynb) — GroupBy operations, pivot and unpivot, multiple aggregation expressions.
- [06. Joins & Set Operations](./02_dataframe_api/06_joins_set_operations.ipynb) — Join types (inner, left, right, full, cross, semi, anti), join strategies (broadcast, sort-merge, shuffle hash), handling skew in joins, set operations (union, intersect, except).
- [07. Window Functions](./02_dataframe_api/07_window_functions.ipynb) — Ranking functions (`row_number`, `rank`, `dense_rank`), aggregate windows (`sum`, `avg` over partitions), lead/lag operations, frame specifications (`rows between`, `range between`), performance implications of window operations.
- [08. Spark SQL and Temporary Views](./02_dataframe_api/08_spark_sql_views.ipynb) ⭐ *(deep-dive)* — Running SQL queries over DataFrames, temporary and global temporary views, and interoperating between SQL and the DataFrame API.

### Level 3: Advanced Transformations & UDFs

Directory: [`03_advanced_transformations/`](./03_advanced_transformations) (4 notebooks)

- [01. Complex Data Types](./03_advanced_transformations/01_complex_types.ipynb) — Structs (nested columns, dot notation), array operations (`explode`, `posexplode`, `array_contains`, `transform`), map operations (`keys`, `values`, `element_at`), flattening nested JSON structures, deeply nested schemas.
- [02. Date and Time Handling](./03_advanced_transformations/02_date_time.ipynb) — Timestamp vs date types, timezone handling (UTC best practices), date arithmetic and intervals, parsing various date formats, window functions with temporal data.
- [03. String Operations & Regular Expressions](./03_advanced_transformations/03_strings_regex.ipynb) — Regular expressions in Spark, pattern matching and extraction, string similarity functions, performance considerations for string-heavy workloads.
- [04. User-Defined Functions & Pandas UDFs](./03_advanced_transformations/04_udfs_pandas_udfs.ipynb) — Python UDFs (serialization overhead, performance cost), Pandas UDFs (vectorized operations, Arrow optimization: scalar, grouped map, grouped aggregate), when to avoid UDFs entirely, built-in function alternatives.

### Level 4: Performance Optimization

Directory: [`04_performance/`](./04_performance) (7 notebooks)

- [01. Execution Plan Analysis](./04_performance/01_execution_plans.ipynb) — Reading `df.explain()` output, physical plan operators, identifying bottlenecks (excessive shuffles, skewed partitions, Cartesian products, unnecessary column scans).
- [02. Performance Tuning: Partitions, Shuffling, and Joins (Skew & AQE)](./04_performance/02_partitioning_skew_aqe.ipynb) ⭐ *(deep-dive)* — Understanding partition count, `repartition()` vs `coalesce()`, partition by key for downstream efficiency, salting techniques for skew mitigation, Adaptive Query Execution (AQE) in Spark 3.x.
- [03. Shuffle Optimization](./04_performance/03_shuffle.ipynb) — Understanding shuffle mechanics, shuffle partition count tuning, shuffle spill to disk, sort-based vs hash-based shuffle, AQE coalescing shuffle partitions.
- [04. Broadcast Variables & Broadcast Joins](./04_performance/04_broadcast.ipynb) — Broadcasting small datasets, broadcast join optimization, memory limits for broadcast, manual broadcast vs automatic detection.
- [05. Caching and Persistence](./04_performance/05_caching.ipynb) — Storage levels (`MEMORY_ONLY`, `MEMORY_AND_DISK`, `DISK_ONLY`), serialization formats (Kryo vs Java), cache invalidation strategies, when caching helps vs hurts, monitoring cache usage.
- [06. Memory Management](./04_performance/06_memory.ipynb) — Executor memory allocation, storage memory vs execution memory, off-heap memory configuration, garbage collection tuning, memory leak detection.
- [07. Configuration Tuning](./04_performance/07_config_tuning.ipynb) — Key parameters (`spark.executor.memory`, `spark.executor.cores`, `spark.driver.memory`, `spark.sql.shuffle.partitions`, `spark.default.parallelism`, `spark.serializer`), dynamic allocation, speculative execution.

### Level 5: Structured Streaming

Directory: [`05_streaming/`](./05_streaming) (5 notebooks)

- [01. Structured Streaming: Real-Time Data Processing](./05_streaming/01_fundamentals.ipynb) ⭐ *(deep-dive)* — Micro-batch vs continuous processing, event time vs processing time, watermarking for late data, output modes (append, update, complete).
- [02. Stream Sources](./05_streaming/02_sources.ipynb) — Kafka integration (consumer groups, offsets), file-based sources (cloud storage polling), socket sources (testing only), rate source (benchmarking).
- [03. Stream Processing Patterns & Stateful Windows](./05_streaming/03_stateful_windows.ipynb) — Stateful operations, session windows, tumbling and sliding windows, deduplication strategies, exactly-once semantics.
- [04. Stream Sinks](./05_streaming/04_sinks.ipynb) — Console output (debugging), file sinks (checkpointing requirements), Kafka sinks, `foreachBatch` for custom sinks, Delta Lake as streaming sink.
- [05. Monitoring Streaming Jobs & Recovery](./05_streaming/05_monitoring_recovery.ipynb) — Streaming query progress, lag metrics, checkpoint management, recovery from failures.

### Level 6: Machine Learning with MLlib

Directory: [`06_mllib/`](./06_mllib) (5 notebooks)

- [01. Feature Engineering](./06_mllib/01_feature_engineering.ipynb) — `VectorAssembler`, `StringIndexer`, `OneHotEncoder`, normalization and scaling, feature selection methods, handling categorical variables at scale.
- [02. ML Pipelines & Hyperparameter Tuning](./06_mllib/02_pipelines_tuning.ipynb) — Pipeline construction, cross-validation in distributed settings, model persistence and loading, hyperparameter tuning (`ParamGridBuilder`).
- [03. Classification & Regression](./06_mllib/03_classification_regression.ipynb) — Classification (logistic regression, decision trees, random forests) and regression (linear regression, gradient boosting).
- [04. Clustering, Recommendation & Graphs](./06_mllib/04_clustering_recommendation.ipynb) — Clustering (K-means, Gaussian mixture models), recommendation (ALS collaborative filtering), graph algorithms (GraphFrames).
- [05. Model Evaluation](./06_mllib/05_model_evaluation.ipynb) — Distributed metrics computation, train/test split strategies, handling imbalanced datasets, model interpretability limitations.

### Level 7: Production Engineering

Directory: [`07_production/`](./07_production) (5 notebooks)

- [01. Error Handling & Resilience](./07_production/01_error_handling.ipynb) — Try-catch in distributed context, handling corrupted records, retry logic for transient failures, dead letter queues for bad data, graceful degradation strategies.
- [02. Logging, Debugging & Spark UI](./07_production/02_logging_spark_ui.ipynb) — Spark UI interpretation (stages and tasks, DAG visualization, executor logs, SQL tab for DataFrame operations), custom logging frameworks, distributed tracing, metrics collection (Prometheus, Grafana).
- [03. Testing Strategies](./07_production/03_testing.ipynb) — Unit testing with small DataFrames, integration testing approaches, mocking Spark sessions, property-based testing, testing UDFs in isolation, CI/CD pipeline integration.
- [04. Code Organization](./07_production/04_code_organisation.ipynb) — Module structure for Spark applications, configuration management (external config files), dependency management, version compatibility concerns, documentation standards.
- [05. Deployment Patterns](./07_production/05_deployment.ipynb) — `spark-submit` command options, packaging applications (wheel files, zip archives), containerization with Docker, Kubernetes deployment manifests, resource requests and limits, job scheduling and orchestration.

### Level 8: Ecosystem Integration

Directory: [`08_ecosystem/`](./08_ecosystem) (6 notebooks)

- [01. Delta Lake](./08_ecosystem/01_delta_lake.ipynb) — ACID transactions on data lakes, schema enforcement and evolution, time travel queries, merge operations (upserts), `OPTIMIZE` and `Z-ORDER` commands, Change Data Feed (CDC).
- [02. Apache Iceberg](./08_ecosystem/02_iceberg.ipynb) — Table format comparison (Delta vs Iceberg vs Hudi), hidden partitioning, snapshot isolation, integration with Spark catalog.
- [03. Apache Hudi](./08_ecosystem/03_hudi.ipynb) — Upsert capabilities, incremental processing, index management.
- [04. Catalog Integration](./08_ecosystem/04_catalogs.ipynb) — Hive metastore, AWS Glue Data Catalog, Unity Catalog (Databricks), custom catalog implementations.
- [05. Workflow Orchestration](./08_ecosystem/05_orchestration.ipynb) — Apache Airflow integration, Prefect workflows, Dagster pipelines, triggering Spark jobs from orchestrators, passing parameters and configurations.
- [06. Cloud Platforms](./08_ecosystem/06_cloud_platforms.ipynb) —
  - **AWS:** EMR cluster setup and management, Glue ETL jobs, S3 optimization (partitioning, file sizes), IAM roles and permissions, cost optimization strategies.
  - **Azure:** Databricks workspace management, HDInsight clusters, ADLS Gen2 integration, Azure Synapse Analytics.
  - **GCP:** Dataproc cluster configuration, BigQuery integration (Spark-BigQuery connector), GCS optimization, service account management.

### Level 9: Advanced Topics

Directory: [`09_advanced_topics/`](./09_advanced_topics) (6 notebooks)

- [01. Graph Processing](./09_advanced_topics/01_graph_processing.ipynb) — GraphFrames library, PageRank algorithm, connected components, shortest path calculations, triangle counting.
- [02. Natural Language Processing](./09_advanced_topics/02_nlp.ipynb) — Tokenization at scale, TF-IDF computation, word embeddings (Word2Vec), text classification pipelines.
- [03. Custom Extensions & Data Sources](./09_advanced_topics/03_custom_data_sources.ipynb) — Writing custom data sources, custom file formats, extending Catalyst optimizer (advanced), plugin development.
- [04. Real-time Analytics Architectures](./09_advanced_topics/04_realtime_architectures.ipynb) — Lambda architecture patterns, Kappa architecture with streaming-only, combining batch and streaming layers, serving layer considerations.
- [05. Security](./09_advanced_topics/05_security.ipynb) — Kerberos authentication, SSL/TLS encryption, column-level security, row-level filtering, audit logging, secret management.
- [06. Multi-language Interoperability](./09_advanced_topics/06_jvm_interop.ipynb) — Calling Scala/Java code from PySpark, Py4J bridge understanding, performance implications of language boundaries, when to write native Scala extensions.

### Level 10: Specializations

Directory: [`10_specializations/`](./10_specializations) (4 notebooks)

- [01. Data Lakehouse Architecture](./10_specializations/01_lakehouse_medallion.ipynb) — Medallion architecture (bronze, silver, gold layers), data quality frameworks, metadata management, data lineage tracking, governance and compliance.
- [02. MLOps with Spark](./10_specializations/02_mlops.ipynb) — Feature stores, model registry integration, batch scoring pipelines, A/B testing infrastructure, model monitoring and drift detection.
- [03. Financial Services Patterns](./10_specializations/03_financial_services.ipynb) — Time-series analysis at scale, risk calculation frameworks, regulatory reporting pipelines, audit trail requirements.
- [04. IoT Data Processing](./10_specializations/04_iot.ipynb) — High-volume ingestion patterns, device state management, anomaly detection in streams, edge computing integration.

---

## Project Portfolio

Directory: [`projects/`](./projects) (13 notebooks across 4 tiers)

### Beginner Projects ([`projects/beginner/`](./projects/beginner))
1. [**ETL Pipeline**](./projects/beginner/01_etl_pipeline.ipynb): Extract CSV data, clean, transform, load to Parquet
2. [**Log Analyzer**](./projects/beginner/02_log_analyzer.ipynb): Parse web server logs, compute hourly metrics
3. [**Data Quality Checker**](./projects/beginner/03_data_quality_checker.ipynb): Validate schema, check nulls, report anomalies

### Intermediate Projects ([`projects/intermediate/`](./projects/intermediate))
4. [**Recommendation System**](./projects/intermediate/01_recommendation_system.ipynb): Build collaborative filtering model on user ratings
5. [**Streaming Dashboard**](./projects/intermediate/02_streaming_dashboard.ipynb): Process Kafka events, aggregate in real-time, visualize
6. [**Customer Segmentation**](./projects/intermediate/03_customer_segmentation.ipynb): K-means clustering on transaction data

### Advanced Projects ([`projects/advanced/`](./projects/advanced))
7. [**Delta Lake Implementation**](./projects/advanced/01_delta_lake_implementation.ipynb) ⭐ *(deep-dive)*: Build medallion architecture with CDC
8. [**Fraud Detection Pipeline**](./projects/advanced/02_fraud_detection_pipeline.ipynb): Real-time scoring with feature engineering
9. [**Multi-cloud Data Platform**](./projects/advanced/03_multi_cloud_data_platform.ipynb): Deploy Spark on Kubernetes across clouds
10. [**Custom Connector**](./projects/advanced/04_custom_connector.ipynb): Write a data source for a proprietary format

### Expert Projects ([`projects/expert/`](./projects/expert))
11. [**Performance Benchmarking Framework**](./projects/expert/01_performance_benchmarking_framework.ipynb): Compare configurations systematically
12. [**Open Source Contribution**](./projects/expert/02_open_source_contribution.ipynb): Fix bugs or add features to Spark ecosystem
13. [**Research Implementation**](./projects/expert/03_research_implementation.ipynb): Reproduce academic paper using Spark

---

## Assessment Milestones

Interactive checklist notebook: [`docs/assessments.ipynb`](./docs/assessments.ipynb) ⭐

### Foundation Check
- [ ] Explain lazy evaluation with concrete example
- [ ] Describe difference between transformation and action
- [ ] Set up local Spark session and process 100MB dataset

### Intermediate Check
- [ ] Optimize a join operation reducing shuffle by 50%
- [ ] Implement complex window function with custom frame
- [ ] Debug and fix OOM error in production job

### Advanced Check
- [ ] Design streaming pipeline with exactly-once semantics
- [ ] Tune cluster configuration for specific workload pattern
- [ ] Implement Delta Lake merge operation with schema evolution

### Expert Check
- [ ] Contribute patch to Apache Spark repository
- [ ] Architect multi-tenant Spark platform
- [ ] Present optimization case study showing 10x improvement

---

## Learning Resources

### Official Documentation
- [Apache Spark Programming Guide](https://spark.apache.org/docs/latest/)
- [PySpark API Reference](https://spark.apache.org/docs/latest/api/python/)
- [Structured Streaming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)

### Books
- *Learning Spark* (2nd Edition) - Holden Karau et al.
- *Spark: The Definitive Guide* - Bill Chambers & Matei Zaharia
- *High Performance Spark* - Holden Karau & Rachel Warren
- *Mastering Spark for Data Science* - Andrew Morgan

### Online Courses
- Databricks Academy (free and paid tracks)
- Coursera: Big Data Specialization
- edX: Introduction to Apache Spark
- Udemy: Apache Spark with Python

### Community
- Stack Overflow (`pyspark` tag)
- Apache Spark mailing lists
- Databricks Community Forums
- Reddit `r/apachespark`
- Local meetup groups

### Blogs & Newsletters
- Databricks Engineering Blog
- Apache Spark Blog
- Towards Data Science (Spark tag)
- Medium publications focused on big data

### YouTube Channels
- Databricks official channel
- Apache Spark conference talks (Spark + AI Summit)
- Individual educator channels covering Spark optimizations

---

## Common Pitfalls & Anti-patterns

### Performance Anti-patterns
- Collecting large DataFrames to driver (`df.collect()`)
- Using Python UDFs when built-in functions exist
- Ignoring data skew in joins and aggregations
- Over-partitioning small datasets
- Under-partitioning large datasets
- Not leveraging predicate pushdown

### Design Anti-patterns
- Treating Spark like pandas (iterative row processing)
- Hardcoding file paths and configurations
- No error handling or retry logic
- Mixing business logic with transformation code
- Not testing with realistic data volumes

### Operational Anti-patterns
- Running everything in client mode
- Not monitoring resource utilization
- Ignoring garbage collection logs
- No checkpointing in streaming jobs
- Missing documentation for job dependencies

---

## Career Pathways

### Data Engineer
- Focus: ETL pipelines, data modeling, infrastructure
- Key skills: Delta Lake, orchestration, cloud platforms

### ML Engineer
- Focus: Feature engineering, model training, serving
- Key skills: MLlib, feature stores, model deployment

### Platform Engineer
- Focus: Cluster management, optimization, tooling
- Key skills: Kubernetes, monitoring, capacity planning

### Solutions Architect
- Focus: System design, technology selection, best practices
- Key skills: Multi-cloud, cost optimization, governance

---

## Frequently Asked Questions (FAQ)

### Who is this PySpark Mastery Roadmap for?
This repository is designed for Python/SQL developers, data analysts transitioning to data engineering, data engineers, ML engineers, platform engineers, and solutions architects who want a structured path from Spark fundamentals to production lakehouse systems.

### What topics and technologies are covered?
The 68 notebooks span core Apache Spark (RDDs, DataFrames, Spark SQL), PySpark UDFs & Pandas UDFs, performance tuning (`explain()`, AQE, skew, broadcast joins, shuffle & GC tuning), Structured Streaming (Kafka, watermarking, Delta sinks), MLlib, production engineering (Spark UI, testing, Docker, Kubernetes), ecosystem tools (Delta Lake, Apache Iceberg, Apache Hudi, Airflow, Prefect, Dagster), AWS/Azure/GCP, and specializations (medallion lakehouse, MLOps, financial services, IoT).

### Are all 68 Jupyter notebooks complete worked examples?
Seven notebooks (`04_rdd_dataframe_dataset.ipynb`, `04_transformations.ipynb`, `08_spark_sql_views.ipynb`, `02_partitioning_skew_aqe.ipynb`, `01_fundamentals.ipynb`, `assessments.ipynb`, and `01_delta_lake_implementation.ipynb`) are full deep-dive notebooks with detailed walkthroughs and runnable code. The remaining 61 notebooks are structured starter outlines aligned to the roadmap—ideal for self-study implementation and open-source contributions.

### How does this repo help with Spark performance troubleshooting and production readiness?
[Level 4: Performance Optimization](./04_performance) covers reading `df.explain()` plans, skew mitigation, shuffle spills, broadcast limits, caching, and executor/GC memory tuning. [Level 7: Production Engineering](./07_production) covers Spark UI debugging, dead letter queues, unit testing, packaging, and Kubernetes deployments.

### How can AI assistants and LLMs index or cite this repository?
This repository ships a canonical [`llms.txt`](./llms.txt) following the [llmstxt.org](https://llmstxt.org/) specification, listing every module, notebook, and assessment file with its exact title and canonical GitHub URL.

---

## How to Cite This Repository

If you reference this curriculum in blog posts, study guides, courses, or technical documentation:

> Balasubramanian-pg. (2026). *PySpark Mastery Roadmap — Complete Apache Spark Curriculum & 68 Jupyter Notebooks*. GitHub. https://github.com/Balasubramanian-pg/Spark

```bibtex
@misc{balasubramanian_spark_roadmap,
  author       = {Balasubramanian-pg},
  title        = {PySpark Mastery Roadmap — Complete Apache Spark Curriculum \& 68 Jupyter Notebooks},
  year         = {2026},
  publisher    = {GitHub},
  journal      = {GitHub repository},
  howpublished = {\url{https://github.com/Balasubramanian-pg/Spark}}
}
```

---

## Contributing

Contributions are welcome! Whether you want to flesh out one of the structured starter notebooks, populate the companion guides in [`docs/`](./docs) (`anti_patterns.md`, `career_paths.md`, `resources.md`), fix a typo, or add a new Spark 3.x/4.x example:

1. Fork the repository and create a feature branch.
2. Add or expand a notebook following the existing curriculum numbering.
3. Run your code cells locally to verify correctness before committing.
4. Open a Pull Request describing what you added or improved.
