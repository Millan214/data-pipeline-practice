# Clean Code Instructions for Data Engineering

This document outlines the engineering standards and best practices for building resilient, maintainable, and scalable data pipelines within the **Databricks and Apache Spark** ecosystem.

## 1. Architectural Foundations

### The Medallion Paradigm
Organize your data logically into three distinct layers to ensure progressive data quality refinement:
*   **Bronze (Raw):** Ingest data "as-is" to preserve full fidelity and history. This acts as your immutable audit trail.
*   **Silver (Cleaned):** Apply deduplication, standardization, and validation checks to create an "Enterprise View" of business entities.
*   **Gold (Business):** Create project-specific, denormalized, and read-optimized datasets (star schemas) ready for consumption.

### The Layered Box Model (Clean Architecture)
Decouple business logic from technical infrastructure using these four logical boxes:
1.  **Entities:** Define domain objects and column names as constants; these must remain agnostic of Spark sessions.
2.  **Use Cases:** Contain **pure transformations**. They should accept a Spark DataFrame and return a new one, regardless of the source format.
3.  **Controllers:** Act as adapters to read/write from external sources (e.g., Delta tables, S3).
4.  **External Interfaces:** Represent the physical storage layer (S3 buckets, APIs).

## 2. PySpark Development Standards

### Use the Transform Pattern
Favor the **`DataFrame.transform()`** method over long chains of `.withColumn()` calls. This promotes:
*   **Modularity:** Chain small, single-responsibility functions.
*   **Readability:** Function names clearly describe the "what" of the operation.
*   **Testability:** Individual logic blocks can be unit-tested in isolation.

### Logic Refactoring & Style
Follow these opinionated guidelines to maintain code quality:
*   **Implicit Column Selection:** Always prefer `F.col('name')` or string references over direct attribute access like `df.name`, which is brittle during variable renaming.
*   **The Three-Expression Rule:** Limit logical operations inside `.filter()` or `F.when()` to **three expressions**. If complexity grows, refactor into named boolean variables for clarity.
*   **Select-as-Contract:** Use a `.select()` statement at the start and end of every major transformation to explicitly define the expected input and output schema.
*   **Avoid UDFs:** Plain Python UDFs are "black boxes" to the Catalyst Optimizer and cause significant serialization overhead. Use **built-in Spark SQL functions** or **Pandas UDFs** (vectorized) instead.

## 3. Orchestration Excellence (Airflow & Lakeflow)

### The Principle of Idempotency
Ensure that running a DAG or task multiple times with the same inputs has exactly the same effect as running it once.
*   Use **UPSERT (MERGE)** or partitioned writes to avoid duplicate data on retries.
*   Treat tasks as atomic units responsible for a single operation (Extract, Transform, or Load separately).

### Avoid Top-Level Code
Do not write code (database queries, API calls) outside of an operator or a decorated task.
*   The Airflow scheduler parses DAG files frequently (every 30 seconds by default); top-level code will trigger these requests repeatedly, crashing the scheduler.
*   Access **Airflow Variables** via Jinja templating (`{{ var.value.key }}`) so they are only evaluated at runtime.

## 4. Quality Gates and Testing

### Data Validation
Implement "Quality Gates" during the transition from Bronze to Silver.
*   **Quarantining:** Instead of silently dropping records that fail validation, divert them to a quarantine table for troubleshooting.
*   Use libraries like **Great Expectations** or **Pandera** to define machine-enforceable rules (e.g., `expect_column_values_to_not_be_null`).

### Testing Strategy
*   **Unit Testing:** Use `pytest` and a shared local `SparkSession` optimized for speed (e.g., `master="local"`, `shuffle.partitions="1"`).
*   **Golden Datasets:** Test logic against small, targeted DataFrames that cover edge cases like nulls and empty strings.
*   **DAG Loader Tests:** Ensure all DAG files can be imported by the scheduler without syntax or dependency errors in your CI/CD pipeline.

## 5. Performance Optimization

*   **Filter Early:** Apply filters as close to the data source as possible to reduce the volume of data in the pipeline.
*   **Minimize Shuffles:** Shuffles are the most expensive Spark operations. Use **`coalesce()`** instead of `repartition()` when reducing partition counts to avoid unnecessary data movement.
*   **Handle Data Skew:** Identify dominant keys using the Spark UI and mitigate skew through **salting** (adding random keys) or enabling **Adaptive Query Execution (AQE)**.
*   **Table Maintenance:** Schedule regular `OPTIMIZE` (for file compaction) and `VACUUM` (to remove old versions) commands to prevent performance degradation.
