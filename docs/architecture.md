# E-Commerce Orders Pipeline Architecture

## Overview

This project processes daily e-commerce order CSV files in Databricks using the medallion architecture: Bronze, Silver, and Gold.

## Data Flow

    Order CSV files
          |
          v
    Unity Catalog Volume
    /Volumes/workspace/ecommerce_bronze/landing_files/
          |
          v
    Auto Loader
          |
          v
    Bronze: workspace.ecommerce_bronze.orders_bronze_lakeflow
          |
          v
    Silver: workspace.ecommerce_silver.orders_silver_lakeflow
          |
          +--------------------+--------------------+
          |                    |                    |
          v                    v                    v
    Daily Gold          Category Gold        City Gold
          |
          v
    Payment Gold
          |
          v
    Validation Notebook

## Bronze Layer

Bronze is a Lakeflow streaming table. Auto Loader reads CSV files incrementally from the Unity Catalog landing volume using an explicit schema.

Bronze adds two audit columns:

- source_file: the file each record came from
- ingested_at: when the record was loaded

Raw records are preserved, including duplicates and invalid values, so the original data remains available for investigation and reprocessing.

## Silver Layer

Silver is a Lakeflow materialized view. It:

- Keeps the latest record for each order_id.
- Drops records with missing order or customer IDs.
- Drops records with invalid quantity or unit price.
- Drops records with discount percentages outside 0 to 100.
- Replaces missing customer names and cities with Unknown.
- Calculates gross_amount, discount_amount, and net_revenue.
- Adds order_year and order_month.

Lakeflow expect_or_drop rules enforce the main data-quality checks.

## Gold Layer

Gold contains four materialized views:

- daily_order_summary_lakeflow
- category_revenue_summary_lakeflow
- city_revenue_summary_lakeflow
- payment_method_summary_lakeflow

Revenue includes Completed orders only. Cancelled and Returned orders remain in Silver and are counted in the daily status summary, but they do not contribute to revenue.

## Incremental Processing

Auto Loader checkpoints track files that have already been processed. When orders_day2.csv was added with 1,000 new orders, Bronze increased from 20,100 to 21,100 rows. The original Day 1 file was not loaded again.

## Validation

The validation notebook checks:

- Bronze is not empty.
- Silver has one row per order_id.
- Silver contains no invalid records.
- Completed net revenue in Silver matches Daily Gold.
- Completed net revenue in Silver matches Category Gold.
- Completed net revenue in Silver matches City Gold.
- Completed net revenue in Silver matches Payment Gold.

If a check fails, an assertion stops the validation task and the Job reports failure.

## Design Decisions

- An explicit schema prevents unexpected CSV type changes.
- Fully qualified Unity Catalog names place each dataset in the correct Bronze, Silver, or Gold schema.
- Raw data is kept in Bronze instead of being cleaned during ingestion.
- Revenue rules are applied consistently in Gold reports.
- Validation runs after the pipeline, so bad output is detected before the Job is marked successful.
