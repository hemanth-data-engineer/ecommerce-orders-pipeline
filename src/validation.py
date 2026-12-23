"""
Validation checks for the e-commerce orders Lakeflow pipeline.

Run this code in a Databricks Python notebook, where the Spark session
is available as `spark`.
"""

import builtins

from pyspark.sql.functions import col, sum as spark_sum


bronze_df = spark.table(
    "workspace.ecommerce_bronze.orders_bronze_lakeflow"
)
silver_df = spark.table(
    "workspace.ecommerce_silver.orders_silver_lakeflow"
)
daily_df = spark.table(
    "workspace.ecommerce_gold.daily_order_summary_lakeflow"
)
category_df = spark.table(
    "workspace.ecommerce_gold.category_revenue_summary_lakeflow"
)
city_df = spark.table(
    "workspace.ecommerce_gold.city_revenue_summary_lakeflow"
)
payment_df = spark.table(
    "workspace.ecommerce_gold.payment_method_summary_lakeflow"
)

bronze_rows = bronze_df.count()
bronze_distinct_orders = (
    bronze_df.select("order_id").distinct().count()
)
silver_rows = silver_df.count()
silver_distinct_orders = (
    silver_df.select("order_id").distinct().count()
)

invalid_silver_rows = silver_df.filter(
    col("order_id").isNull()
    | col("customer_id").isNull()
    | (col("quantity") <= 0)
    | col("unit_price").isNull()
    | (col("unit_price") <= 0)
    | (col("discount_percent") < 0)
    | (col("discount_percent") > 100)
).count()

silver_revenue = (
    silver_df.filter(col("order_status") == "Completed")
    .agg(spark_sum("net_revenue").alias("revenue"))
    .first()["revenue"]
)
daily_revenue = (
    daily_df.agg(spark_sum("net_revenue").alias("revenue"))
    .first()["revenue"]
)
category_revenue = (
    category_df.agg(spark_sum("net_revenue").alias("revenue"))
    .first()["revenue"]
)
city_revenue = (
    city_df.agg(spark_sum("net_revenue").alias("revenue"))
    .first()["revenue"]
)
payment_revenue = (
    payment_df.agg(spark_sum("net_revenue").alias("revenue"))
    .first()["revenue"]
)

print("Bronze rows:", bronze_rows)
print("Bronze distinct orders:", bronze_distinct_orders)
print("Silver rows:", silver_rows)
print("Silver distinct orders:", silver_distinct_orders)
print("Invalid Silver rows:", invalid_silver_rows)
print(
    "Silver completed net revenue:",
    builtins.round(silver_revenue, 2),
)
print("Daily Gold net revenue:", builtins.round(daily_revenue, 2))
print(
    "Category Gold net revenue:",
    builtins.round(category_revenue, 2),
)
print("City Gold net revenue:", builtins.round(city_revenue, 2))
print(
    "Payment Gold net revenue:",
    builtins.round(payment_revenue, 2),
)

assert bronze_rows > 0, "Bronze table is empty"
assert silver_rows == silver_distinct_orders, (
    "Duplicate order IDs found in Silver"
)
assert invalid_silver_rows == 0, "Invalid rows found in Silver"
assert abs(silver_revenue - daily_revenue) < 0.01, (
    "Daily Gold revenue does not match Silver"
)
assert abs(silver_revenue - category_revenue) < 0.01, (
    "Category Gold revenue does not match Silver"
)
assert abs(silver_revenue - city_revenue) < 0.01, (
    "City Gold revenue does not match Silver"
)
assert abs(silver_revenue - payment_revenue) < 0.01, (
    "Payment Gold revenue does not match Silver"
)

print("E-commerce Lakeflow validation passed successfully")
