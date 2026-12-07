import sys
from pyspark.sql import SparkSession, Window, functions as F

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
        # used only to pick the most advanced copy of an order
        "progress": [
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
        ],
    },
}

table, day = sys.argv[1], sys.argv[2]
cfg = TABLES[table]
target = f"silver.{table}"

spark = SparkSession.builder.appName(f"silver_{table}_{day}").getOrCreate()

src = f"hdfs://namenode:8020/bronze/olist/{table}/ingest_date={day}/"
df = spark.read.option("header", True).csv(src)

for c in cfg["timestamps"]:
    df = df.withColumn(c, F.to_timestamp(c))
df = df.withColumn("ingest_date", F.lit(day).cast("date"))

# keep one row per key: the most advanced copy
rank = Window.partitionBy(*cfg["keys"]).orderBy(
    F.greatest(*[F.col(c) for c in cfg["progress"]]).desc_nulls_last()
)
df = (df.withColumn("_rn", F.row_number().over(rank))
        .filter("_rn = 1").drop("_rn"))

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