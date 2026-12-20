# Builds gold.daily_sales_by_state: one row per purchase date + customer state.
# Usage: gold_daily_sales_by_state.py <day>   e.g. gold_daily_sales_by_state.py 2017-06-01
# Run gold_fct_orders.py for the same day first: this job reads gold.fct_orders.
import sys
from pyspark.sql import SparkSession, functions as F
from quality_checks import run_gate

day = sys.argv[1]
target = "gold.daily_sales_by_state"

spark = SparkSession.builder.appName(f"gold_daily_sales_by_state_{day}").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS gold")

orders = spark.table("silver.orders")
items = spark.table("silver.order_items")
payments = spark.table("silver.order_payments")
reviews = spark.table("silver.order_reviews")
fct = spark.table("gold.fct_orders")
customers = spark.table("silver.customers").select("customer_id", "customer_state")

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

# 3. Rebuild those dates completely from gold.fct_orders
canceled = F.col("order_status").isin("canceled", "unavailable")
revenue_amount = F.col("items_revenue")

daily = (fct.join(dates, "purchase_date")
         .join(customers, "customer_id", "left")
         .groupBy("purchase_date", "customer_state")
         .agg(
             F.count("*").alias("orders"),
             F.sum(F.when(canceled, 1).otherwise(0)).alias("canceled_orders"),
             F.sum(F.when(~canceled, revenue_amount).otherwise(F.lit(0))).alias("revenue"),
             F.sum(F.when(canceled, revenue_amount).otherwise(F.lit(0))).alias("lost_revenue"),
             F.round(F.avg("days_to_deliver"), 1).alias("avg_days_to_deliver"),
             F.sum(F.when(F.col("is_late"), 1).otherwise(0)).alias("late_orders"),
         ))
# Quality gate: stop here if the batch is bad, before anything is written
run_gate(daily, "daily_sales_by_state", ["purchase_date", "customer_state"])
# 4. First run only: create the table, split by purchase date
if not spark.catalog.tableExists(target):
    daily.writeTo(target).using("iceberg").partitionedBy(F.col("purchase_date")).create()
else:
    # 5. Replace only the dates present in this batch, leave the others alone
    daily.writeTo(target).overwritePartitions()

print(f"rows after: {spark.table(target).count()}")