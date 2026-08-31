# Client 360 Data Engineering Case Study

## Project Overview

This project demonstrates the design and implementation of a Client 360 (C360) data pipeline using Databricks, PySpark, Delta Lake, and Databricks Jobs.

The pipeline ingests multiple client-related source datasets, performs data validation and transformation, and produces curated Client 360 datasets for downstream analytics and business use.

## Business Objective

The objective of this case study is to design and implement a Client 360 (C360) data pipeline that consolidates multiple client-related datasets into curated and analytics-ready datasets.

The solution focuses on:

- Data validation and quality checks
- Source data ingestion
- Incremental and full load
- Data transformation using PySpark
- Delta Lake storage
- Pipeline orchestration using Databricks Jobs

## Technology Stack

- **Databricks** – Data engineering platform for pipeline development and execution
- **PySpark** – Data ingestion, validation, transformation, and processing
- **Delta Lake** – Storage format for raw and transformed datasets
- **Databricks Jobs** – Pipeline orchestration and scheduling

## Assumptions

The following assumptions were made based on the case study requirements and the available sample data:
1. The provided sample data is assumed to represent all relevant business patterns. Any unobserved edge cases are treated as potential data quality issues rather than missing transformation logic.
2. The pipeline is assumed to run every morning and process data available up to the previous day.
3. A product holding is considered **current** only when its corresponding product event status is `Approved`. All other statuses are treated as non-current.
4. Only current product holdings are included in `C360_CLIENT_PRODUCT_SIGNALS`.
5. A reporting week is defined as Monday through Sunday. For example, `2026-02-08` is considered a Sunday and the end of the reporting week.
6. When there is a discrepancy between a documented data type and the actual data type observed in the sample data, the sample data is treated as the implementation reference.
7. Source data is assumed to be available in Delta format for pipeline processing.
8. The pipeline is assumed to run on weekends as part of the daily processing schedule.
9. Incremental loads are assumed to contain both new and potentially repeated records. Left anti joins are used to prevent previously ingested records from being duplicated in the raw Delta layer.
10. When multiple marketing preference records exist for the same client, the record with the most recent `CONSENT_UPDATE_TIMESTAMP` is considered the client's current preference.

## Data Pipeline Overview

The Client 360 pipeline (C360_Daily_Pipeline) processes four source datasets:

- Client
- Client Product Events
- Client Banking Channel Activities
- Client Marketing Preferences

The pipeline follows the workflow below:

Task 1: C360_Ingestion
- Source Data
- → Data Validation  
- → Data Ingestion
- → Raw Delta Layer

Task 2: C360_Transformation
- → Data Transformation  
- → Target Data Validation  
- → C360 Output Load

The desired outcome of the pipeline will be:

- C360_CLIENT
- C360_CLIENT_PRODUCTS
- C360_CLIENT_PRODUCT_SIGNALS
- C360_CLIENT_BANKING_SIGNALS
- C360_CLIENT_PREFERENCES

## Architecture

![Client 360 Architecture](Client360_Cloud_Based_Architecture.png)

## Data Flow

![Client 360 Data Flow](Client360_Data_Flow_Diagram.png)

## Entity Relationship Diagram

![Client 360 ERD](ERD.png)

## Key Design Decision

### 1. Source-Specific Loading Strategy

A source-specific loading strategy was selected based on the conceptual behavior of each dataset. `RAW_CLIENT` uses a full overwrite load, while the event and activity-based datasets use incremental loading.

### 2. Incremental Load Deduplication

Left anti joins are used during incremental ingestion to prevent records already موجود in the raw Delta layer from being loaded again.

### 3. Product Holding Period Calculation

`C360_CLIENT_PRODUCTS` uses the `LEAD` window function to derive and update `END_DATE`, allowing consecutive product events to define the effective holding period of a product.

### 4. Different Signal Aggregation Logic

Although `C360_CLIENT_PRODUCT_SIGNALS` and `C360_CLIENT_BANKING_SIGNALS` have similar client-level signal structures, they represent different business concepts.

- **Product Signals** provide a weekly breakdown of current product holdings and product-related status.
- **Banking Signals** aggregate one-time banking channel interactions and activity counts within the relevant reporting period.

### 5. Latest Marketing Preference Selection

When multiple marketing preference records exist for the same client, `ROW_NUMBER()` is used to retain the most recent record based on `CONSENT_UPDATE_TIMESTAMP`.

### 6. Pipeline Orchestration

Databricks Jobs orchestrates the pipeline by executing `C360_Ingestion` followed by the dependent `C360_Transformation` task, with scheduled daily execution.

### 7. Historical C360 Snapshot Retention

The transformed C360 datasets are stored as daily snapshots using a `snapshot_date` path, allowing historical outputs to be retained while supporting safe reruns within the same day.

## Pipeline Implementation

The Client 360 pipeline is implemented using two Databricks PySpark notebooks:

- **C360_Ingestion** – Validates source data and loads the source datasets into the Raw Delta layer.
- **C360_Transformation** – Reads the Raw Delta tables, applies transformation and business logic, performs target validation, and loads the C360 transformed datasets.

The pipeline is orchestrated through the `C360_Daily_Pipeline` Databricks Job:

C360_Ingestion  
→ C360_Transformation

The transformation process generates the following C360 outputs:

- `C360_CLIENT`
- `C360_CLIENT_PRODUCTS`
- `C360_CLIENT_PRODUCT_SIGNALS`
- `C360_CLIENT_BANKING_SIGNALS`
- `C360_CLIENT_PREFERENCES`

The job uses Databricks Serverless Compute and is scheduled to run daily at 3:00 AM EST.

## Future Enhancements

The following improvements could be considered for a production-scale implementation:

- CI/CD for automated deployment
- Automated testing
- Pipeline monitoring and alerting
- Enhanced error handling and logging
- A more comprehensive data quality framework
- Further evaluate historical data retention, snapshot management, and data lifecycle strategies as the solution evolves toward a larger-scale production implementation.
