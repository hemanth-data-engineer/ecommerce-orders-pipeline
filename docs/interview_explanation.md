# Interview Explanation

## Two-Minute Project Explanation

I built an end-to-end e-commerce orders data pipeline in Databricks. Daily order CSV files arrive in a Unity Catalog Volume. I used Auto Loader to load the files incrementally into a Bronze streaming table, so old files are not loaded again.

In the Silver layer, I removed duplicate order IDs, dropped invalid quantity and unit-price records, replaced missing customer names and cities with Unknown, and calculated gross amount, discount amount, and net revenue. I used Lakeflow expect_or_drop rules for data-quality checks.

In the Gold layer, I created daily, category, city, and payment-method revenue reports. Revenue is calculated from Completed orders only, while Cancelled and Returned orders are still counted in the daily status summary.

I automated the project with a Databricks Job. The first task runs the Lakeflow Pipeline, and the second task runs a validation notebook. The Job has a daily 9:00 AM IST schedule, a file-arrival trigger, retries, and failure email notifications.

For validation, I checked Bronze and Silver counts, duplicate order IDs, invalid Silver records, and revenue reconciliation between Silver and all four Gold reports. After adding a second file with 1,000 new orders, Bronze increased from 20,100 to 21,100 rows, which proved incremental loading worked correctly.

## Important Interview Points

### Why Auto Loader?

Auto Loader tracks processed files with a checkpoint. It loads only new files, which avoids duplicate loading and reduces processing time.

### Why Bronze, Silver, and Gold?

Bronze keeps raw data for audit and reprocessing. Silver contains cleaned and trusted records. Gold contains business-ready aggregated reports.

### How did you handle duplicates?

I used row_number over a window partitioned by order_id and ordered by ingested_at descending. I kept only row number 1, which is the latest record for each order.

### How did you handle bad data?

Lakeflow expect_or_drop rules removed records with missing IDs, invalid quantity, invalid unit price, or invalid discount. Missing customer names and cities were replaced with Unknown.

### How did you calculate revenue?

Gross amount is quantity multiplied by unit price. Discount amount is gross amount multiplied by discount percentage and divided by 100. Net revenue is gross amount minus discount amount. Only Completed orders contribute to revenue.

### How did you validate the pipeline?

I compared record counts and distinct order IDs, checked that invalid Silver rows were zero, and reconciled completed net revenue between Silver and every Gold report.

### How is the pipeline automated?

A Databricks Job runs the Lakeflow Pipeline first and validation second. It has a daily schedule, a file-arrival trigger, retry settings, and failure notifications.

## Verified Results

- Initial Bronze rows: 20,100
- Initial Silver rows: 19,984
- Invalid Silver rows: 0
- Initial completed net revenue: 57,630,757.6
- Bronze rows after incremental load: 21,100
- Silver rows after incremental load: 20,984
- Daily Gold rows after incremental load: 210
- Complete Job manual test: Succeeded in 1 minute 35 seconds
