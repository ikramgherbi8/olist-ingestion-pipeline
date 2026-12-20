# Builds gold.fct_orders: one row per order, for the orders that got new data on a given day.
# Usage: gold_fct_orders.py <day>   e.g. gold_fct_orders.py 2017-06-01
import sys
from pyspark.sql import SparkSession, Window, functions as F
from quality_checks import run_gate

day = sys.argv[1]
target = "gold.fct_orders"

spark = SparkSession.builder.appName(f"gold_fct_orders_{day}").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS gold")

orders = spark.table("silver.orders")
items = spark.table("silver.order_items")
payments = spark.table("silver.order_payments")
reviews = spark.table("silver.order_reviews")

# 1. Orders with something new on this day, in any of the four silver tables
on_day = F.col("ingest_date") == F.lit(day).cast("date")
changed = (orders.filter(on_day).select("order_id")
           .union(items.filter(on_day).select("order_id"))
           .union(payments.filter(on_day).select("order_id"))
           .union(reviews.filter(on_day).select("order_id"))
           .distinct())

# 2. Per-order totals from items and payments
item_agg = (items.join(changed, "order_id")
            .groupBy("order_id")
            .agg(F.count("*").alias("item_count"),
                 F.sum("price").alias("items_revenue"),
                 F.sum("freight_value").alias("freight_total")))

pay_agg = (payments.join(changed, "order_id")
           .groupBy("order_id")
           .agg(F.sum("payment_value").alias("payment_total")))

# 3. Latest review per order (review_id only breaks exact ties, so reruns match)
rank = Window.partitionBy("order_id").orderBy(
    F.col("review_creation_date").desc_nulls_last(),
    F.col("review_answer_timestamp").desc_nulls_last(),
    F.col("review_id").desc())
last_review = (reviews.join(changed, "order_id")
               .withColumn("_rn", F.row_number().over(rank))
               .filter("_rn = 1")
               .select("order_id", "review_score"))

# 4. One row per changed order, plus the computed columns
purchase = F.col("order_purchase_timestamp")
delivered = F.col("order_delivered_customer_date")
estimated = F.col("order_estimated_delivery_date")
late_days = F.datediff(delivered, estimated)

fct = (orders.join(changed, "order_id")
       .join(item_agg, "order_id", "left")
       .join(pay_agg, "order_id", "left")
       .join(last_review, "order_id", "left")
       .select(
           "order_id", "customer_id", "order_status",
           F.to_date(purchase).alias("purchase_date"),
           "order_purchase_timestamp", "order_approved_at",
           "order_delivered_carrier_date", "order_delivered_customer_date",
           "order_estimated_delivery_date",
           F.coalesce("item_count", F.lit(0)).alias("item_count"),
           F.coalesce("items_revenue", F.lit(0)).alias("items_revenue"),
           F.coalesce("freight_total", F.lit(0)).alias("freight_total"),
           F.coalesce("payment_total", F.lit(0)).alias("payment_total"),
           "review_score",
           F.datediff("order_approved_at", purchase).alias("approval_delay_days"),
           F.datediff(delivered, purchase).alias("days_to_deliver"),
           F.when(late_days.isNotNull(), F.greatest(late_days, F.lit(0))).alias("days_late"),
           F.when(late_days.isNotNull(), late_days > 0).alias("is_late"),
       ))
# Quality gate: stop here if the batch is bad, before anything is written
run_gate(fct, "fct_orders", ["order_id"])
# 5. First run only: create the table from this batch
if not spark.catalog.tableExists(target):
    fct.writeTo(target).using("iceberg").create()

# 6. Upsert: rows are rebuilt from the current silver, so a match is always overwritten
fct.createOrReplaceTempView("batch")
spark.sql(f"""
    MERGE INTO {target} t USING batch s ON t.order_id = s.order_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

print(f"{target}: {spark.table(target).count()} rows after day {day}")