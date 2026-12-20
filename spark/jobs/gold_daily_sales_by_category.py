# Builds gold.daily_sales_by_category: one row per purchase date + English product category.
# Usage: gold_daily_sales_by_category.py <day>   e.g. gold_daily_sales_by_category.py 2017-06-01
# Reads silver only, so no other gold job needs to run first.
import sys
from pyspark.sql import SparkSession, functions as F
from quality_checks import run_gate
day = sys.argv[1]
target = "gold.daily_sales_by_category"

spark = SparkSession.builder.appName(f"gold_daily_sales_by_category_{day}").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS gold")

orders = spark.table("silver.orders")
items = spark.table("silver.order_items")
payments = spark.table("silver.order_payments")
reviews = spark.table("silver.order_reviews")
products = spark.table("silver.products").select("product_id", "product_category_name")
translation = spark.table("silver.category_translation")

# 1. Orders with something new on this day, in any of the four silver tables
on_day = F.col("ingest_date") == F.lit(day).cast("date")
changed = (orders.filter(on_day).select("order_id")
           .union(items.filter(on_day).select("order_id"))
           .union(payments.filter(on_day).select("order_id"))
           .union(reviews.filter(on_day).select("order_id"))
           .distinct())

# 2. Purchase dates of those orders: the only lines of the table that can change
dates = (orders.join(changed, "order_id")
         .select(F.to_date("order_purchase_timestamp").alias("purchase_date"))
         .distinct())

# 3. All orders bought on those dates (status + purchase date)
orders_d = (orders
            .select("order_id", "order_status",
                    F.to_date("order_purchase_timestamp").alias("purchase_date"))
            .join(dates, "purchase_date"))

# 4. Items with their English category (fallback: Portuguese name, then "unknown")
items_cat = (items.select("order_id", "product_id", "price", "freight_value")
             .join(products, "product_id", "left")
             .join(translation, "product_category_name", "left")
             .withColumn("category",
                         F.coalesce(F.col("product_category_name_english"),
                                    F.col("product_category_name"),
                                    F.lit("unknown"))))

# 5. Rebuild those dates completely
canceled = F.col("order_status").isin("canceled", "unavailable")

daily = (orders_d.join(items_cat, "order_id")
         .groupBy("purchase_date", "category")
         .agg(
             F.countDistinct("order_id").alias("orders"),
             F.countDistinct(F.when(canceled, F.col("order_id"))).alias("canceled_orders"),
             F.sum(F.when(~canceled, 1).otherwise(0)).alias("items_sold"),
             F.sum(F.when(~canceled, F.col("price")).otherwise(F.lit(0))).alias("revenue"),
             F.sum(F.when(canceled, F.col("price")).otherwise(F.lit(0))).alias("lost_revenue"),
             F.sum(F.when(~canceled, F.col("freight_value")).otherwise(F.lit(0))).alias("freight"),
         ))
# Quality gate: stop here if the batch is bad, before anything is written
run_gate(daily, "daily_sales_by_category", ["purchase_date", "category"])
# 6. First run only: create the table, split by purchase date
if not spark.catalog.tableExists(target):
    daily.writeTo(target).using("iceberg").partitionedBy(F.col("purchase_date")).create()
else:
    # 7. Replace only the dates present in this batch, leave the others alone
    daily.writeTo(target).overwritePartitions()

print(f"rows after: {spark.table(target).count()}")