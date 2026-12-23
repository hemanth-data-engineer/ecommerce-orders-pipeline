# Databricks Job Configuration

## Job

Job name: ecommerce_orders_daily_job

## Tasks

### Task 1: run_ecommerce_lakeflow

- Type: Pipeline
- Pipeline: ecommerce_orders_lakeflow_pipeline
- Full refresh: Off
- Purpose: Incrementally load new order files and refresh Bronze, Silver, and Gold datasets.

Full refresh is off so Auto Loader processes only new files during normal runs.

Retry policy:

- Maximum retries: 2
- Total attempts: 3
- Wait between retries: 5 minutes
- Retry on timeout: Off

### Task 2: validate_ecommerce_orders

- Type: Notebook
- Notebook: ecommerce_orders_validation
- Compute: Serverless
- Depends on: run_ecommerce_lakeflow
- Run if dependencies: All succeeded
- Purpose: Verify counts, duplicate handling, invalid records, and revenue reconciliation.

## Triggers

The Job has two triggers:

1. Daily schedule at 09:00 Asia/Calcutta.
2. File-arrival trigger on /Volumes/workspace/ecommerce_bronze/landing_files/.

The file-arrival trigger starts processing when a new order file arrives. The daily schedule provides a regular processing time.

## Notifications

- Email notification: On failure
- Start notification: Off
- Success notification: Off
- Mute notifications for skipped runs: On
- Mute notifications for canceled runs: On

## Manual Test Result

The complete Job was manually tested successfully:

- Duration: 1 minute 35 seconds
- run_ecommerce_lakeflow: Succeeded
- validate_ecommerce_orders: Succeeded

## Failure Handling

If the pipeline task fails, Databricks retries it according to the retry policy. If it still fails, the validation task does not run and a failure email is sent.

If validation assertions fail, the validation task and Job fail, and a failure email is sent.
