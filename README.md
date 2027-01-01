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
| [**`01. Foundations/`**](./01.%20Foundations) | 4 | Local/cluster setup, distributed computing fundamentals, Spark driver/executor architecture, cluster managers (YARN, K8s, Standalone), and RDDs vs. DataFrames vs. Datasets. |
| [**`02. DataFrame API/`**](./02.%20DataFrame%20API) | 8 | File formats (CSV, JSON, Parquet, Avro, ORC, Delta), JDBC & cloud storage, schemas (`StructType`), transformations, aggregations, joins, window functions, and Spark SQL views. |
| [**`03. Advanced Transformations/`**](./03.%20Advanced%20Transformations) | 4 | Complex nested types (structs, arrays, maps), date/time & timezone handling, string/regex operations, Python UDFs, and vectorized Pandas UDFs (Arrow). |
| [**`04. Performance Optimization/`**](./04.%20Performance%20Optimization) | 7 | Execution plans (`df.explain()`), partitioning, data skew & AQE, shuffle optimization, broadcast joins, caching/persistence, memory & GC tuning, and key Spark configs. |
| [**`05. Structured Streaming/`**](./05.%20Structured%20Streaming) | 5 | Structured Streaming fundamentals, Kafka/file/socket/rate sources, stateful operations & session/sliding windows, watermarking, sinks, checkpointing, and failure recovery. |
| [**`06. Machine Learning With MLlib/`**](./06.%20Machine%20Learning%20With%20MLlib) | 5 | Distributed feature engineering (`VectorAssembler`, indexers/encoders), ML pipelines & hyperparameter tuning, classification, regression, clustering, ALS recommendations, and evaluation. |
| [**`07. Production Engineering/`**](./07.%20Production%20Engineering) | 5 | Error handling & resilience (DLQs, retries), logging & Spark UI interpretation, unit/integration testing, code organization, Docker/Kubernetes deployment, and `spark-submit`. |
| [**`08. Ecosystem Integration/`**](./08.%20Ecosystem%20Integration) | 6 | Delta Lake, Apache Iceberg, Apache Hudi, catalogs (Hive, Glue, Unity Catalog), orchestration (Airflow, Prefect, Dagster), and AWS/Azure/GCP cloud platforms. |
| [**`09. Advanced Topics/`**](./09.%20Advanced%20Topics) | 6 | GraphFrames processing, NLP at scale, custom data sources & Catalyst extensions, Lambda/Kappa real-time architectures, Kerberos/TLS security, and Py4J/JVM interop. |
| [**`10. Specializations/`**](./10.%20Specializations) | 4 | Medallion lakehouse architecture, MLOps with Spark (feature stores, drift detection), financial services time-series/risk patterns, and IoT streaming pipelines. |
| [**`12. Projects/`**](./12.%20Projects) | 13 | Hands-on portfolio notebooks across 4 tiers: Beginner (3), Intermediate (3), Advanced (4), and Expert (3). |
| [**`11. Docs/`**](./11.%20Docs) | 1 | [Assessment Milestones](./11.%20Docs/01.%20Assessments.ipynb) notebook plus companion documentation files. |

**Total:** **68 Jupyter notebooks** (54 curriculum lessons + 13 portfolio projects + 1 assessment checklist), plus Markdown reference files. Deep-dive worked examples are marked with **⭐** below; remaining notebooks are structured starter outlines ready for hands-on completion and community PRs.

---

## Learning Path by Role

| Target Role | Focus & Key Skills | Recommended Path |
| :--- | :--- | :--- |
| **Data Engineer** | ETL pipelines, data modeling, Delta Lake, orchestration, cloud platforms | [`01. Foundations/`](./01.%20Foundations) → [`02. DataFrame API/`](./02.%20DataFrame%20API) → [`04. Performance Optimization/`](./04.%20Performance%20Optimization) → [`08. Ecosystem Integration/`](./08.%20Ecosystem%20Integration) → [`12. Projects/01. Beginner/`](./12.%20Projects/01.%20Beginner) & [`12. Projects/03. Advanced/01. Delta Lake Implementation.ipynb`](./12.%20Projects/03.%20Advanced/01.%20Delta%20Lake%20Implementation.ipynb) |
| **ML Engineer** | Feature engineering, model training, feature stores, model deployment | [`01. Foundations/`](./01.%20Foundations) → [`02. DataFrame API/`](./02.%20DataFrame%20API) → [`03. Advanced Transformations/04. UDFs And Pandas UDFs.ipynb`](./03.%20Advanced%20Transformations/04.%20UDFs%20And%20Pandas%20UDFs.ipynb) → [`06. Machine Learning With MLlib/`](./06.%20Machine%20Learning%20With%20MLlib) → [`10. Specializations/02. MLOps With Spark.ipynb`](./10.%20Specializations/02.%20MLOps%20With%20Spark.ipynb) |
| **Platform Engineer** | Cluster management, optimization, Kubernetes, monitoring, capacity planning | [`01. Foundations/03. Spark Architecture.ipynb`](./01.%20Foundations/03.%20Spark%20Architecture.ipynb) → [`04. Performance Optimization/`](./04.%20Performance%20Optimization) → [`07. Production Engineering/`](./07.%20Production%20Engineering) → [`09. Advanced Topics/05. Security.ipynb`](./09.%20Advanced%20Topics/05.%20Security.ipynb) → [`12. Projects/03. Advanced/03. Multi-Cloud Data Platform.ipynb`](./12.%20Projects/03.%20Advanced/03.%20Multi-Cloud%20Data%20Platform.ipynb) |
| **Solutions Architect** | System design, multi-cloud, cost optimization, governance | [`01. Foundations/`](./01.%20Foundations) → [`05. Structured Streaming/`](./05.%20Structured%20Streaming) → [`08. Ecosystem Integration/`](./08.%20Ecosystem%20Integration) → [`09. Advanced Topics/04. Real-Time Architectures.ipynb`](./09.%20Advanced%20Topics/04.%20Real-Time%20Architectures.ipynb) → [`10. Specializations/`](./10.%20Specializations) |

---

## Complete Curriculum & Notebook Index

### Level 1: Foundations & Architecture

Directory: [`01. Foundations/`](./01.%20Foundations) (4 notebooks)

- [01. Environment Setup](./01.%20Foundations/01.%20Environment%20Setup.ipynb) — Local mode vs cluster mode, installing PySpark via pip vs conda, configuring `SPARK_HOME` and environment variables, Jupyter integration (`findspark`, `pyspark.sql.SparkSession`).
- [02. Distributed Computing Fundamentals](./01.%20Foundations/02.%20Distributed%20Computing.ipynb) — MapReduce paradigm and its limitations, in-memory computing advantages, fault tolerance mechanisms (lineage, checkpoints), data locality and network overhead.
- [03. Spark Architecture Deep Dive](./01.%20Foundations/03.%20Spark%20Architecture.ipynb) — Driver program lifecycle, executor processes and task scheduling, cluster managers comparison (Standalone mode, Apache YARN, Kubernetes native support, Mesos legacy), block manager and shuffle service.
- [04. Introduction to Apache Spark: RDDs, DataFrames & Datasets](./01.%20Foundations/04.%20RDD%2C%20DataFrame%2C%20And%20Dataset.ipynb) ⭐ *(deep-dive)* — **RDDs** (low-level API, when they still matter), **DataFrames** (Catalyst optimizer, Tungsten execution engine), **Datasets** (type-safe operations, Scala/Java focus), understanding the transition from RDD to DataFrame API.

### Level 2: DataFrame API Proficiency

Directory: [`02. DataFrame API/`](./02.%20DataFrame%20API) (8 notebooks)

- [01. File Formats Deep Dive](./02.%20DataFrame%20API/01.%20File%20Formats.ipynb) — CSV (headers, schemas, malformed records), JSON (nested structures, multi-line JSON), Parquet (columnar storage, predicate pushdown, compression codecs), Avro (schema evolution, binary format), ORC (Hive integration), Delta Lake (ACID transactions, time travel).
- [02. JDBC & Cloud Storage Integration](./02.%20DataFrame%20API/02.%20JDBC%20And%20Cloud%20Storage.ipynb) — Reading from databases (JDBC connectors, partitioning strategies) and cloud storage integration (S3, ADLS, GCS).
- [03. Schema Management](./02.%20DataFrame%20API/03.%20Schema%20Management.ipynb) — Inferring vs defining schemas explicitly, `StructType`, `StructField`, `ArrayType`, `MapType`, schema evolution challenges, handling null values and type coercion.
- [04. Working with Spark DataFrames: Transformations & Actions](./02.%20DataFrame%20API/04.%20Transformations.ipynb) ⭐ *(deep-dive)* — Column-wise operations (`withColumn`, `select`, `drop`, `pyspark.sql.functions`, expression syntax vs function calls) and row-wise operations (filtering conditions, sampling strategies).
- [05. Aggregations](./02.%20DataFrame%20API/05.%20Aggregations.ipynb) — GroupBy operations, pivot and unpivot, multiple aggregation expressions.
- [06. Joins & Set Operations](./02.%20DataFrame%20API/06.%20Joins%20And%20Set%20Operations.ipynb) — Join types (inner, left, right, full, cross, semi, anti), join strategies (broadcast, sort-merge, shuffle hash), handling skew in joins, set operations (union, intersect, except).
- [07. Window Functions](./02.%20DataFrame%20API/07.%20Window%20Functions.ipynb) — Ranking functions (`row_number`, `rank`, `dense_rank`), aggregate windows (`sum`, `avg` over partitions), lead/lag operations, frame specifications (`rows between`, `range between`), performance implications of window operations.
- [08. Spark SQL and Temporary Views](./02.%20DataFrame%20API/08.%20Spark%20SQL%20Views.ipynb) ⭐ *(deep-dive)* — Running SQL queries over DataFrames, temporary and global temporary views, and interoperating between SQL and the DataFrame API.

### Level 3: Advanced Transformations & UDFs

Directory: [`03. Advanced Transformations/`](./03.%20Advanced%20Transformations) (4 notebooks)

- [01. Complex Data Types](./03.%20Advanced%20Transformations/01.%20Complex%20Types.ipynb) — Structs (nested columns, dot notation), array operations (`explode`, `posexplode`, `array_contains`, `transform`), map operations (`keys`, `values`, `element_at`), flattening nested JSON structures, deeply nested schemas.
- [02. Date and Time Handling](./03.%20Advanced%20Transformations/02.%20Date%20And%20Time.ipynb) — Timestamp vs date types, timezone handling (UTC best practices), date arithmetic and intervals, parsing various date formats, window functions with temporal data.
- [03. String Operations & Regular Expressions](./03.%20Advanced%20Transformations/03.%20Strings%20And%20Regex.ipynb) — Regular expressions in Spark, pattern matching and extraction, string similarity functions, performance considerations for string-heavy workloads.
- [04. User-Defined Functions & Pandas UDFs](./03.%20Advanced%20Transformations/04.%20UDFs%20And%20Pandas%20UDFs.ipynb) — Python UDFs (serialization overhead, performance cost), Pandas UDFs (vectorized operations, Arrow optimization: scalar, grouped map, grouped aggregate), when to avoid UDFs entirely, built-in function alternatives.

### Level 4: Performance Optimization

Directory: [`04. Performance Optimization/`](./04.%20Performance%20Optimization) (7 notebooks)

- [01. Execution Plan Analysis](./04.%20Performance%20Optimization/01.%20Execution%20Plans.ipynb) — Reading `df.explain()` output, physical plan operators, identifying bottlenecks (excessive shuffles, skewed partitions, Cartesian products, unnecessary column scans).
- [02. Performance Tuning: Partitions, Shuffling, and Joins (Skew & AQE)](./04.%20Performance%20Optimization/02.%20Partitioning%2C%20Skew%2C%20And%20AQE.ipynb) ⭐ *(deep-dive)* — Understanding partition count, `repartition()` vs `coalesce()`, partition by key for downstream efficiency, salting techniques for skew mitigation, Adaptive Query Execution (AQE) in Spark 3.x.
- [03. Shuffle Optimization](./04.%20Performance%20Optimization/03.%20Shuffle%20Optimization.ipynb) — Understanding shuffle mechanics, shuffle partition count tuning, shuffle spill to disk, sort-based vs hash-based shuffle, AQE coalescing shuffle partitions.
- [04. Broadcast Variables & Broadcast Joins](./04.%20Performance%20Optimization/04.%20Broadcast%20Joins.ipynb) — Broadcasting small datasets, broadcast join optimization, memory limits for broadcast, manual broadcast vs automatic detection.
- [05. Caching and Persistence](./04.%20Performance%20Optimization/05.%20Caching%20And%20Persistence.ipynb) — Storage levels (`MEMORY_ONLY`, `MEMORY_AND_DISK`, `DISK_ONLY`), serialization formats (Kryo vs Java), cache invalidation strategies, when caching helps vs hurts, monitoring cache usage.
- [06. Memory Management](./04.%20Performance%20Optimization/06.%20Memory%20Management.ipynb) — Executor memory allocation, storage memory vs execution memory, off-heap memory configuration, garbage collection tuning, memory leak detection.
- [07. Configuration Tuning](./04.%20Performance%20Optimization/07.%20Configuration%20Tuning.ipynb) — Key parameters (`spark.executor.memory`, `spark.executor.cores`, `spark.driver.memory`, `spark.sql.shuffle.partitions`, `spark.default.parallelism`, `spark.serializer`), dynamic allocation, speculative execution.

### Level 5: Structured Streaming

Directory: [`05. Structured Streaming/`](./05.%20Structured%20Streaming) (5 notebooks)

- [01. Structured Streaming: Real-Time Data Processing](./05.%20Structured%20Streaming/01.%20Streaming%20Fundamentals.ipynb) ⭐ *(deep-dive)* — Micro-batch vs continuous processing, event time vs processing time, watermarking for late data, output modes (append, update, complete).
- [02. Stream Sources](./05.%20Structured%20Streaming/02.%20Stream%20Sources.ipynb) — Kafka integration (consumer groups, offsets), file-based sources (cloud storage polling), socket sources (testing only), rate source (benchmarking).
- [03. Stream Processing Patterns & Stateful Windows](./05.%20Structured%20Streaming/03.%20Stateful%20Windows.ipynb) — Stateful operations, session windows, tumbling and sliding windows, deduplication strategies, exactly-once semantics.
- [04. Stream Sinks](./05.%20Structured%20Streaming/04.%20Stream%20Sinks.ipynb) — Console output (debugging), file sinks (checkpointing requirements), Kafka sinks, `foreachBatch` for custom sinks, Delta Lake as streaming sink.
- [05. Monitoring Streaming Jobs & Recovery](./05.%20Structured%20Streaming/05.%20Monitoring%20And%20Recovery.ipynb) — Streaming query progress, lag metrics, checkpoint management, recovery from failures.

### Level 6: Machine Learning with MLlib

Directory: [`06. Machine Learning With MLlib/`](./06.%20Machine%20Learning%20With%20MLlib) (5 notebooks)

- [01. Feature Engineering](./06.%20Machine%20Learning%20With%20MLlib/01.%20Feature%20Engineering.ipynb) — `VectorAssembler`, `StringIndexer`, `OneHotEncoder`, normalization and scaling, feature selection methods, handling categorical variables at scale.
- [02. ML Pipelines & Hyperparameter Tuning](./06.%20Machine%20Learning%20With%20MLlib/02.%20Pipelines%20And%20Tuning.ipynb) — Pipeline construction, cross-validation in distributed settings, model persistence and loading, hyperparameter tuning (`ParamGridBuilder`).
- [03. Classification & Regression](./06.%20Machine%20Learning%20With%20MLlib/03.%20Classification%20And%20Regression.ipynb) — Classification (logistic regression, decision trees, random forests) and regression (linear regression, gradient boosting).
- [04. Clustering, Recommendation & Graphs](./06.%20Machine%20Learning%20With%20MLlib/04.%20Clustering%20And%20Recommendation.ipynb) — Clustering (K-means, Gaussian mixture models), recommendation (ALS collaborative filtering), graph algorithms (GraphFrames).
- [05. Model Evaluation](./06.%20Machine%20Learning%20With%20MLlib/05.%20Model%20Evaluation.ipynb) — Distributed metrics computation, train/test split strategies, handling imbalanced datasets, model interpretability limitations.

### Level 7: Production Engineering

Directory: [`07. Production Engineering/`](./07.%20Production%20Engineering) (5 notebooks)

- [01. Error Handling & Resilience](./07.%20Production%20Engineering/01.%20Error%20Handling.ipynb) — Try-catch in distributed context, handling corrupted records, retry logic for transient failures, dead letter queues for bad data, graceful degradation strategies.
- [02. Logging, Debugging & Spark UI](./07.%20Production%20Engineering/02.%20Logging%20And%20Spark%20UI.ipynb) — Spark UI interpretation (stages and tasks, DAG visualization, executor logs, SQL tab for DataFrame operations), custom logging frameworks, distributed tracing, metrics collection (Prometheus, Grafana).
- [03. Testing Strategies](./07.%20Production%20Engineering/03.%20Testing%20Strategies.ipynb) — Unit testing with small DataFrames, integration testing approaches, mocking Spark sessions, property-based testing, testing UDFs in isolation, CI/CD pipeline integration.
- [04. Code Organization](./07.%20Production%20Engineering/04.%20Code%20Organization.ipynb) — Module structure for Spark applications, configuration management (external config files), dependency management, version compatibility concerns, documentation standards.
- [05. Deployment Patterns](./07.%20Production%20Engineering/05.%20Deployment%20Patterns.ipynb) — `spark-submit` command options, packaging applications (wheel files, zip archives), containerization with Docker, Kubernetes deployment manifests, resource requests and limits, job scheduling and orchestration.

### Level 8: Ecosystem Integration

Directory: [`08. Ecosystem Integration/`](./08.%20Ecosystem%20Integration) (6 notebooks)

- [01. Delta Lake](./08.%20Ecosystem%20Integration/01.%20Delta%20Lake.ipynb) — ACID transactions on data lakes, schema enforcement and evolution, time travel queries, merge operations (upserts), `OPTIMIZE` and `Z-ORDER` commands, Change Data Feed (CDC).
- [02. Apache Iceberg](./08.%20Ecosystem%20Integration/02.%20Apache%20Iceberg.ipynb) — Table format comparison (Delta vs Iceberg vs Hudi), hidden partitioning, snapshot isolation, integration with Spark catalog.
- [03. Apache Hudi](./08.%20Ecosystem%20Integration/03.%20Apache%20Hudi.ipynb) — Upsert capabilities, incremental processing, index management.
- [04. Catalog Integration](./08.%20Ecosystem%20Integration/04.%20Catalog%20Integration.ipynb) — Hive metastore, AWS Glue Data Catalog, Unity Catalog (Databricks), custom catalog implementations.
- [05. Workflow Orchestration](./08.%20Ecosystem%20Integration/05.%20Workflow%20Orchestration.ipynb) — Apache Airflow integration, Prefect workflows, Dagster pipelines, triggering Spark jobs from orchestrators, passing parameters and configurations.
- [06. Cloud Platforms](./08.%20Ecosystem%20Integration/06.%20Cloud%20Platforms.ipynb) —
  - **AWS:** EMR cluster setup and management, Glue ETL jobs, S3 optimization (partitioning, file sizes), IAM roles and permissions, cost optimization strategies.
  - **Azure:** Databricks workspace management, HDInsight clusters, ADLS Gen2 integration, Azure Synapse Analytics.
  - **GCP:** Dataproc cluster configuration, BigQuery integration (Spark-BigQuery connector), GCS optimization, service account management.

### Level 9: Advanced Topics

Directory: [`09. Advanced Topics/`](./09.%20Advanced%20Topics) (6 notebooks)

- [01. Graph Processing](./09.%20Advanced%20Topics/01.%20Graph%20Processing.ipynb) — GraphFrames library, PageRank algorithm, connected components, shortest path calculations, triangle counting.
- [02. Natural Language Processing](./09.%20Advanced%20Topics/02.%20Natural%20Language%20Processing.ipynb) — Tokenization at scale, TF-IDF computation, word embeddings (Word2Vec), text classification pipelines.
- [03. Custom Extensions & Data Sources](./09.%20Advanced%20Topics/03.%20Custom%20Data%20Sources.ipynb) — Writing custom data sources, custom file formats, extending Catalyst optimizer (advanced), plugin development.
- [04. Real-time Analytics Architectures](./09.%20Advanced%20Topics/04.%20Real-Time%20Architectures.ipynb) — Lambda architecture patterns, Kappa architecture with streaming-only, combining batch and streaming layers, serving layer considerations.
- [05. Security](./09.%20Advanced%20Topics/05.%20Security.ipynb) — Kerberos authentication, SSL/TLS encryption, column-level security, row-level filtering, audit logging, secret management.
- [06. Multi-language Interoperability](./09.%20Advanced%20Topics/06.%20JVM%20Interoperability.ipynb) — Calling Scala/Java code from PySpark, Py4J bridge understanding, performance implications of language boundaries, when to write native Scala extensions.

### Level 10: Specializations

Directory: [`10. Specializations/`](./10.%20Specializations) (4 notebooks)

- [01. Data Lakehouse Architecture](./10.%20Specializations/01.%20Lakehouse%20Medallion%20Architecture.ipynb) — Medallion architecture (bronze, silver, gold layers), data quality frameworks, metadata management, data lineage tracking, governance and compliance.
- [02. MLOps with Spark](./10.%20Specializations/02.%20MLOps%20With%20Spark.ipynb) — Feature stores, model registry integration, batch scoring pipelines, A/B testing infrastructure, model monitoring and drift detection.
- [03. Financial Services Patterns](./10.%20Specializations/03.%20Financial%20Services%20Patterns.ipynb) — Time-series analysis at scale, risk calculation frameworks, regulatory reporting pipelines, audit trail requirements.
- [04. IoT Data Processing](./10.%20Specializations/04.%20IoT%20Data%20Processing.ipynb) — High-volume ingestion patterns, device state management, anomaly detection in streams, edge computing integration.

---

## Project Portfolio

Directory: [`12. Projects/`](./12.%20Projects) (13 notebooks across 4 tiers)

### Beginner Projects ([`12. Projects/01. Beginner/`](./12.%20Projects/01.%20Beginner))
1. [**ETL Pipeline**](./12.%20Projects/01.%20Beginner/01.%20ETL%20Pipeline.ipynb): Extract CSV data, clean, transform, load to Parquet
2. [**Log Analyzer**](./12.%20Projects/01.%20Beginner/02.%20Log%20Analyzer.ipynb): Parse web server logs, compute hourly metrics
3. [**Data Quality Checker**](./12.%20Projects/01.%20Beginner/03.%20Data%20Quality%20Checker.ipynb): Validate schema, check nulls, report anomalies

### Intermediate Projects ([`12. Projects/02. Intermediate/`](./12.%20Projects/02.%20Intermediate))
4. [**Recommendation System**](./12.%20Projects/02.%20Intermediate/01.%20Recommendation%20System.ipynb): Build collaborative filtering model on user ratings
5. [**Streaming Dashboard**](./12.%20Projects/02.%20Intermediate/02.%20Streaming%20Dashboard.ipynb): Process Kafka events, aggregate in real-time, visualize
6. [**Customer Segmentation**](./12.%20Projects/02.%20Intermediate/03.%20Customer%20Segmentation.ipynb): K-means clustering on transaction data

### Advanced Projects ([`12. Projects/03. Advanced/`](./12.%20Projects/03.%20Advanced))
7. [**Delta Lake Implementation**](./12.%20Projects/03.%20Advanced/01.%20Delta%20Lake%20Implementation.ipynb) ⭐ *(deep-dive)*: Build medallion architecture with CDC
8. [**Fraud Detection Pipeline**](./12.%20Projects/03.%20Advanced/02.%20Fraud%20Detection%20Pipeline.ipynb): Real-time scoring with feature engineering
9. [**Multi-cloud Data Platform**](./12.%20Projects/03.%20Advanced/03.%20Multi-Cloud%20Data%20Platform.ipynb): Deploy Spark on Kubernetes across clouds
10. [**Custom Connector**](./12.%20Projects/03.%20Advanced/04.%20Custom%20Connector.ipynb): Write a data source for a proprietary format

### Expert Projects ([`12. Projects/04. Expert/`](./12.%20Projects/04.%20Expert))
11. [**Performance Benchmarking Framework**](./12.%20Projects/04.%20Expert/01.%20Performance%20Benchmarking%20Framework.ipynb): Compare configurations systematically
12. [**Open Source Contribution**](./12.%20Projects/04.%20Expert/02.%20Open%20Source%20Contribution.ipynb): Fix bugs or add features to Spark ecosystem
13. [**Research Implementation**](./12.%20Projects/04.%20Expert/03.%20Research%20Implementation.ipynb): Reproduce academic paper using Spark

---

## Assessment Milestones

Interactive checklist notebook: [`11. Docs/01. Assessments.ipynb`](./11.%20Docs/01.%20Assessments.ipynb) ⭐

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
Seven notebooks (`04. RDD, DataFrame, And Dataset.ipynb`, `04. Transformations.ipynb`, `08. Spark SQL Views.ipynb`, `02. Partitioning, Skew, And AQE.ipynb`, `01. Streaming Fundamentals.ipynb`, `01. Assessments.ipynb`, and `01. Delta Lake Implementation.ipynb`) are full deep-dive notebooks with detailed walkthroughs and runnable code. The remaining 61 notebooks are structured starter outlines aligned to the roadmap—ideal for self-study implementation and open-source contributions.

### How does this repo help with Spark performance troubleshooting and production readiness?
[Level 4: Performance Optimization](./04.%20Performance%20Optimization) covers reading `df.explain()` plans, skew mitigation, shuffle spills, broadcast limits, caching, and executor/GC memory tuning. [Level 7: Production Engineering](./07.%20Production%20Engineering) covers Spark UI debugging, dead letter queues, unit testing, packaging, and Kubernetes deployments.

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

Contributions are welcome! Whether you want to flesh out one of the structured starter notebooks, populate the companion guides in [`11. Docs/`](./11.%20Docs) (`02. Anti-Patterns.md`, `03. Career Paths.md`, `04. Resources.md`), fix a typo, or add a new Spark 3.x/4.x example:

1. Fork the repository and create a feature branch.
2. Add or expand a notebook following the existing curriculum numbering.
3. Run your code cells locally to verify correctness before committing.
4. Open a Pull Request describing what you added or improved.
