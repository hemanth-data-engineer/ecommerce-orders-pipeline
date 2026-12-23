from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    count,
    current_timestamp,
    lit,
    month,
    round as spark_round,
    row_number,
    sum as spark_sum,
    trim,
    when,
    year,
)
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

landing_path = "/Volumes/workspace/ecommerce_bronze/landing_files/"

orders_schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("customer_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("product", StringType(), True),
    StructField("category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("discount_percent", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("order_date", DateType(), True),
])


@dp.table(
    name="workspace.ecommerce_bronze.orders_bronze_lakeflow",
    comment="Raw e-commerce orders loaded incrementally with Auto Loader",
)
def orders_bronze_lakeflow():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(orders_schema)
        .load(landing_path)
        .withColumn("source_file", col("_metadata.file_path"))
        .withColumn("ingested_at", current_timestamp())
    )


@dp.materialized_view(
    name="workspace.ecommerce_silver.orders_silver_lakeflow",
    comment="Cleaned and deduplicated e-commerce orders",
)
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_quantity", "quantity > 0")
@dp.expect_or_drop("valid_unit_price", "unit_price IS NOT NULL AND unit_price > 0")
@dp.expect_or_drop(
    "valid_discount",
    "discount_percent >= 0 AND discount_percent <= 100",
)
def orders_silver_lakeflow():
    bronze_df = spark.read.table(
        "workspace.ecommerce_bronze.orders_bronze_lakeflow"
    )

    latest_order_window = Window.partitionBy("order_id").orderBy(
        col("ingested_at").desc()
    )

    return (
        bronze_df
        .withColumn("row_num", row_number().over(latest_order_window))
        .filter(col("row_num") == 1)
        .drop("row_num")
        .withColumn(
            "customer_name",
            coalesce(trim(col("customer_name")), lit("Unknown")),
        )
        .withColumn(
            "city",
            coalesce(trim(col("city")), lit("Unknown")),
        )
        .withColumn(
            "gross_amount",
            spark_round(col("quantity") * col("unit_price"), 2),
        )
        .withColumn(
            "discount_amount",
            spark_round(
                col("gross_amount") * col("discount_percent") / 100,
                2,
            ),
        )
        .withColumn(
            "net_revenue",
            spark_round(col("gross_amount") - col("discount_amount"), 2),
        )
        .withColumn("order_year", year(col("order_date")))
        .withColumn("order_month", month(col("order_date")))
    )


@dp.materialized_view(
    name="workspace.ecommerce_gold.daily_order_summary_lakeflow",
    comment="Daily e-commerce order and revenue summary",
)
def daily_order_summary_lakeflow():
    silver_df = spark.read.table(
        "workspace.ecommerce_silver.orders_silver_lakeflow"
    )

    return (
        silver_df.groupBy("order_date")
        .agg(
            count("order_id").alias("total_orders"),
            spark_sum(
                when(col("order_status") == "Completed", 1).otherwise(0)
            ).alias("completed_orders"),
            spark_sum(
                when(col("order_status") == "Cancelled", 1).otherwise(0)
            ).alias("cancelled_orders"),
            spark_sum(
                when(col("order_status") == "Returned", 1).otherwise(0)
            ).alias("returned_orders"),
            spark_round(
                spark_sum(
                    when(
                        col("order_status") == "Completed",
                        col("net_revenue"),
                    ).otherwise(0)
                ),
                2,
            ).alias("net_revenue"),
        )
        .orderBy("order_date")
    )


@dp.materialized_view(
    name="workspace.ecommerce_gold.category_revenue_summary_lakeflow",
    comment="Completed-order revenue summary by category",
)
def category_revenue_summary_lakeflow():
    silver_df = spark.read.table(
        "workspace.ecommerce_silver.orders_silver_lakeflow"
    )
    completed_df = silver_df.filter(col("order_status") == "Completed")

    return (
        completed_df.groupBy("category")
        .agg(
            count("order_id").alias("completed_orders"),
            spark_sum("quantity").alias("total_quantity"),
            spark_round(spark_sum("gross_amount"), 2).alias("gross_revenue"),
            spark_round(spark_sum("discount_amount"), 2).alias("total_discount"),
            spark_round(spark_sum("net_revenue"), 2).alias("net_revenue"),
            spark_round(avg("net_revenue"), 2).alias("average_order_value"),
        )
        .orderBy(col("net_revenue").desc())
    )


@dp.materialized_view(
    name="workspace.ecommerce_gold.city_revenue_summary_lakeflow",
    comment="Completed-order revenue summary by city",
)
def city_revenue_summary_lakeflow():
    silver_df = spark.read.table(
        "workspace.ecommerce_silver.orders_silver_lakeflow"
    )
    completed_df = silver_df.filter(col("order_status") == "Completed")

    return (
        completed_df.groupBy("city")
        .agg(
            count("order_id").alias("completed_orders"),
            spark_round(spark_sum("net_revenue"), 2).alias("net_revenue"),
            spark_round(avg("net_revenue"), 2).alias("average_order_value"),
        )
        .orderBy(col("net_revenue").desc())
    )


@dp.materialized_view(
    name="workspace.ecommerce_gold.payment_method_summary_lakeflow",
    comment="Completed-order revenue summary by payment method",
)
def payment_method_summary_lakeflow():
    silver_df = spark.read.table(
        "workspace.ecommerce_silver.orders_silver_lakeflow"
    )
    completed_df = silver_df.filter(col("order_status") == "Completed")

    return (
        completed_df.groupBy("payment_method")
        .agg(
            count("order_id").alias("completed_orders"),
            spark_round(spark_sum("net_revenue"), 2).alias("net_revenue"),
            spark_round(avg("net_revenue"), 2).alias("average_order_value"),
        )
        .orderBy(col("net_revenue").desc())
    )
