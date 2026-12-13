import sys
from pyspark.sql import SparkSession, Window, functions as F

from quality_checks import run_gate

TABLES = {
    "orders": {
        "keys": ["order_id"],
        "timestamps": [
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
        "casts": {},
        "progress": [
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
        ],
    },
    "order_items": {
        "keys": ["order_id", "order_item_id"],
        "timestamps": ["shipping_limit_date"],
        "casts": {
            "order_item_id": "int",
            "price": "decimal(10,2)",
            "freight_value": "decimal(10,2)",
        },
        "progress": [],
    },
    "order_payments": {
        "keys": ["order_id", "payment_sequential"],
        "timestamps": [],
        "casts": {
            "payment_sequential": "int",
            "payment_installments": "int",
            "payment_value": "decimal(10,2)",
        },
        "progress": [],
    },
    "order_reviews": {
        "keys": ["review_id", "order_id"],
        "timestamps": ["review_creation_date", "review_answer_timestamp"],
        "casts": {"review_score": "int"},
        "progress": ["review_creation_date", "review_answer_timestamp"],
    },
}

table, day = sys.argv[1], sys.argv[2]
cfg = TABLES[table]
target = f"silver.{table}"

spark = SparkSession.builder.appName(f"silver_{table}_{day}").getOrCreate()

src = f"hdfs://namenode:8020/bronze/olist/{table}/ingest_date={day}/"
df = (spark.read.option("header", True)
      .option("multiLine", True)
      .option("escape", '"')
      .csv(src))

for c in cfg["timestamps"]:
    df = df.withColumn(c, F.to_timestamp(c))
for c, t in cfg["casts"].items():
    df = df.withColumn(c, F.col(c).cast(t))
df = df.withColumn("ingest_date", F.lit(day).cast("date"))

# keep one row per key: the most advanced copy, or the last row of the file
if cfg["progress"]:
    order = F.greatest(*[F.col(c) for c in cfg["progress"]]).desc_nulls_last()
else:
    order = F.struct(*[F.col(c) for c in df.columns]).desc()
rank = Window.partitionBy(*cfg["keys"]).orderBy(order)
df = (df.withColumn("_rn", F.row_number().over(rank))
        .filter("_rn = 1").drop("_rn"))

# stop here if the batch breaks a rule, before anything is written
run_gate(df, table, cfg["keys"])

if not spark.catalog.tableExists(target):
    df.writeTo(target).using("iceberg").create()

df.createOrReplaceTempView("batch")
on = " AND ".join(f"t.{k} = s.{k}" for k in cfg["keys"])
spark.sql(f"""
    MERGE INTO {target} t USING batch s ON {on}
    WHEN MATCHED AND s.ingest_date >= t.ingest_date THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

print(f"{target}: {spark.table(target).count()} rows after day {day}")