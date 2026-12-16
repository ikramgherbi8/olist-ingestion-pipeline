# Loads the static reference files (copied to HDFS once) into silver tables.
# Each run rebuilds the tables completely, so it is safe to rerun.
from pyspark.sql import SparkSession, functions as F

from quality_checks import run_gate

BASE = "hdfs://namenode:8020/bronze/olist/reference"

# silver table name: (file name, key column)
TABLES = {
    "customers": ("olist_customers_dataset.csv", "customer_id"),
    "products": ("olist_products_dataset.csv", "product_id"),
    "sellers": ("olist_sellers_dataset.csv", "seller_id"),
    "geolocation": ("olist_geolocation_dataset.csv", "geolocation_zip_code_prefix"),
    "category_translation": ("product_category_name_translation.csv", "product_category_name"),
}

# Numeric product columns (the "lenght" spelling is how the source file names them)
PRODUCT_NUMBERS = [
    "product_name_lenght", "product_description_lenght", "product_photos_qty",
    "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm",
]

spark = SparkSession.builder.appName("silver_reference").getOrCreate()

for table, (file_name, key) in TABLES.items():
    # Read as text; zip codes stay text so leading zeros are kept
    df = (spark.read.option("header", True)
          .option("multiLine", True)
          .option("escape", '"')
          .csv(f"{BASE}/{file_name}"))

    if table == "products":
        for c in PRODUCT_NUMBERS:
            df = df.withColumn(c, F.col(c).cast("int"))

    if table == "geolocation":
        # The source has many rows per zip prefix. Reduce to one row per
        # prefix: average position, most common city and state.
        df = df.groupBy(key).agg(
            F.avg(F.col("geolocation_lat").cast("double")).alias("geolocation_lat"),
            F.avg(F.col("geolocation_lng").cast("double")).alias("geolocation_lng"),
            F.mode("geolocation_city").alias("geolocation_city"),
            F.mode("geolocation_state").alias("geolocation_state"),
        )
    else:
        # Remove exact duplicate rows
        df = df.dropDuplicates()

    # Stop the whole job if the data breaks a rule, before writing this table
    run_gate(df, table, [key])
    # Create the table, or replace its content if it already exists
    df.writeTo(f"silver.{table}").using("iceberg").createOrReplace()
    print(f"silver.{table}: {spark.table(f'silver.{table}').count()} rows")