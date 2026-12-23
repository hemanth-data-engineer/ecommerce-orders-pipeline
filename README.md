# E-Commerce Orders Data Pipeline

An end-to-end Databricks data engineering project that incrementally loads daily e-commerce order files, cleans and validates the data, and publishes business-ready revenue reports.

## Business Problem

An online shopping company receives order files every day. The data can contain duplicate orders, missing customer details, invalid quantities, and missing prices. The business needs reliable daily, category, city, and payment-method revenue reports without manually reloading old files.

## Architecture

    Daily order CSV files
            |
            v
    Unity Catalog Volume
            |
            v
    Auto Loader
            |
            v
    Bronze: raw orders
            |
            v
    Silver: cleaned and deduplicated orders
            |
            v
    Gold: daily, category, city, and payment reports
            |
            v
    Validation Notebook

The Lakeflow Declarative Pipeline performs the Bronze, Silver, and Gold transformations. A Databricks Job runs the pipeline first and validation second.

## Technologies Used

- Databricks Free Edition
- Apache Spark and PySpark
- Delta Lake
- Unity Catalog
- Auto Loader
- Lakeflow Declarative Pipelines
- Databricks Jobs
- Python and SQL
- Git and GitHub

## Data Model

### Bronze

Table: workspace.ecommerce_bronze.orders_bronze_lakeflow

Bronze stores raw order records exactly as received, together with source_file and ingested_at audit columns.

### Silver

Dataset: workspace.ecommerce_silver.orders_silver_lakeflow

Silver applies these rules:

- Keep one latest record per order_id.
- Require a valid order_id and customer_id.
- Require quantity greater than zero.
- Require a non-null unit_price greater than zero.
- Require discount_percent between 0 and 100.
- Replace missing customer_name and city values with Unknown.
- Calculate gross_amount, discount_amount, and net_revenue.
- Add order_year and order_month.
- Keep Completed, Cancelled, and Returned orders for status analysis.

### Gold

Gold contains four business reports:

- workspace.ecommerce_gold.daily_order_summary_lakeflow
- workspace.ecommerce_gold.category_revenue_summary_lakeflow
- workspace.ecommerce_gold.city_revenue_summary_lakeflow
- workspace.ecommerce_gold.payment_method_summary_lakeflow

Revenue is calculated from Completed orders only. The daily report also counts Completed, Cancelled, and Returned orders.

## Incremental Processing

Auto Loader tracks processed files through its checkpoint. When orders_day2.csv containing 1,000 new orders was added, the next pipeline run loaded only those 1,000 records. It did not reload orders_day1.csv.

## Automation

Job: ecommerce_orders_daily_job

Tasks:

1. run_ecommerce_lakeflow
2. validate_ecommerce_orders

The validation task runs only when the pipeline task succeeds.

Triggers:

- Daily schedule at 09:00 Asia/Calcutta
- File-arrival trigger on /Volumes/workspace/ecommerce_bronze/landing_files/

Reliability settings:

- Pipeline task retries: 2 retries, 3 total attempts
- Retry wait: 5 minutes
- Failure email notification enabled
- Skipped and canceled run notifications muted

## Verified Results

Initial load:

- Bronze rows: 20,100
- Bronze distinct orders: 20,000
- Silver rows: 19,984
- Invalid Silver rows: 0
- Completed net revenue: 57,630,757.6
- Silver revenue matched all four Gold reports

After the incremental orders_day2.csv load:

- Bronze rows: 21,100
- Bronze distinct orders: 21,000
- Silver rows: 20,984
- Silver distinct orders: 20,984
- Invalid Silver rows: 0
- Daily Gold rows: 210
- Category Gold rows: 4
- City Gold rows: 7
- Payment Gold rows: 4

The complete Job was manually tested successfully in 1 minute 35 seconds.

## Repository Structure

    ecommerce-orders-pipeline/
    |-- README.md
    |-- assets/
    |   `-- architecture.mmd
    |-- docs/
    |   |-- architecture.md
    |   |-- interview_explanation.md
    |   `-- job_configuration.md
    |-- sample_data/
    |   `-- orders_sample.csv
    `-- src/
        |-- generate_orders_data.py
        |-- lakeflow_pipeline.py
        `-- validation.py

## Key Learning Outcomes

- Incremental file ingestion with Auto Loader
- Medallion architecture with Bronze, Silver, and Gold layers
- Data-quality expectations with expect_or_drop
- Deduplication using window functions
- Revenue reconciliation between Silver and Gold
- Job dependencies, retries, schedules, and file-arrival triggers
- Failure notifications and production-style validation
