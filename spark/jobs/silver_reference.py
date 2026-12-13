from pyspark.sql import SparkSession, functions as F

from quality_checks import run_gate

BASE = "hdfs://namenode:8020/bronze/olist/reference"

# table: (file name, key)
TABLES = {
    "customers": ("olist_customers_dataset.csv", "customer_id"),
    "products": ("olist_products_dataset.csv", "product_id"),
    "sellers": ("olist_sellers_dataset.csv", "seller_id"),
    "geolocation": ("olist_geolocation_dataset.csv", "geolocation_zip_code_prefix"),
    "category_translation": ("product_category_name_translation.csv", "product_category_name"),
}

PRODUCT_NUMBERS = [
    "product_name_lenght", "product_description_lenght", "product_photos_qty",
    "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm",
]

spark = SparkSession.builder.appName("silver_reference").getOrCreate()

for table, (file_name, key) in TABLES.items():
    df = (spark.read.option("header", True)
          .option("multiLine", True)
          .option("escape", '"')
          .csv(f"{BASE}/{file_name}"))

    if table == "products":
        for c in PRODUCT_NUMBERS:
            df = df.withColumn(c, F.col(c).cast("int"))

    if table == "geolocation":
        df = df.groupBy(key).agg(
            F.avg(F.col("geolocation_lat").cast("double")).alias("geolocation_lat"),
            F.avg(F.col("geolocation_lng").cast("double")).alias("geolocation_lng"),
            F.mode("geolocation_city").alias("geolocation_city"),
            F.mode("geolocation_state").alias("geolocation_state"),
        )
    else:
        df = df.dropDuplicates()

    run_gate(df, table, [key])
    df.writeTo(f"silver.{table}").using("iceberg").createOrReplace()
    print(f"silver.{table}: {spark.table(f'silver.{table}').count()} rows")