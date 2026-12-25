# olist-ingestion-pipeline

Automated, incremental lakehouse ingestion: Airflow, NiFi, HDFS, Spark, Iceberg, Great Expectations

## Overview

A replayer simulates a source system that delivers Olist e-commerce data one day at a time. Each day is validated, loaded into a lakehouse and aggregated. Everything runs locally with Docker Compose.

Flow: replayer, Airflow FileSensor, Python validation (with quarantine), NiFi, HDFS bronze (append-only), Spark + Iceberg silver (incremental, with Great Expectations checks), incremental gold. Hive Metastore is the catalog.

## Replayer

`src/replayer.py` delivers the dataset into a landing folder one day at a time, to mimic data arriving over time. Reference data is written once, then each day gets its own folder with orders, order items, payments and reviews. Reviews are written last, so their presence tells the pipeline that the day is complete. A delay option sets the pause between days.

## Validation

`src/validate.py` checks one day of landed files before anything else touches it.

- File level: the expected files exist and are readable.
- Row level: each row is well formed.
- Duplicate keys within the day.

Good rows go to `data/validated/<day>/`. Bad rows, or the whole day if the files themselves are bad, go to `data/quarantine/<day>/`. The script is stateless and skips a day that is already done, so running it twice is safe.

Not done yet: value checks, and checking that items and payments match an order.

## Orchestration

The Airflow DAG `olist_validate_day` runs once per day:

1. Waits for the day's reviews file.
2. Validates the day. If the whole day is quarantined, the remaining tasks are skipped.
3. Runs the four silver jobs, one after another.
4. Runs the three gold jobs.

Spark jobs are started with `docker exec` through the Docker socket, mounted on the scheduler only.

NiFi runs outside the DAG and must have copied the day to bronze before the silver tasks start.

## Bronze (NiFi)

A NiFi flow (ListFile, FetchFile, PutHDFS) copies validated files into HDFS without changing them. Bronze is append-only: each day is written once and never modified. The flow is exported in `nifi/flows/olist_bronze_ingest.json`.

Layout: `/bronze/olist/<table>/ingest_date=<day>/<table>.csv`, for orders, order_items, order_payments and order_reviews.

If the flow is rerun, clear the ListFile state and delete the existing HDFS files first, because PutHDFS fails on conflicts.

## Silver (Spark + Iceberg)

`spark/jobs/silver.py` is one generic PySpark job. It processes one table and one day per run:

1. Reads the day's bronze files.
2. Casts columns to their types.
3. Keeps one row per key (the most advanced timestamp wins).
4. Runs the Great Expectations checks. If one fails, the job stops and nothing is written.
5. Merges the result into an Iceberg table in the `silver` namespace.

The checks are in `spark/jobs/quality_checks.py` (keys not null and unique, no empty or negative amounts, valid order status, review score between 1 and 5). Great Expectations is installed in the Spark master image (`spark/Dockerfile`).

The merge only updates a row if the incoming `ingest_date` is greater than or equal to the existing one, so reruns do not change the result. Each silver table keeps an `ingest_date` column.

Keys:

| Table | Key |
|---|---|
| orders | order_id |
| order_items | order_id, order_item_id |
| order_payments | order_id, payment_sequential |
| order_reviews | review_id, order_id |

Catalog settings are in `spark/conf/spark-defaults.conf` (Iceberg on Hive Metastore, warehouse in HDFS).

Run (Git Bash on Windows, the job runs on the Spark cluster):

```
MSYS_NO_PATHCONV=1 docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/silver.py <table> <day>
```

For example, `orders 2017-06-01`. The job prints the table row count after the merge.

## Reference data

Customers, products, sellers, geolocation and the category translation are static, so they are loaded once, without NiFi. Copy the files into HDFS, then run the job:

```
MSYS_NO_PATHCONV=1 docker compose cp data/landing/reference namenode:/tmp/reference
MSYS_NO_PATHCONV=1 docker compose exec namenode hdfs dfs -put -f /tmp/reference /bronze/olist/
MSYS_NO_PATHCONV=1 docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/silver_reference.py
```

`spark/jobs/silver_reference.py` cleans each file, runs the same checks and overwrites the matching `silver` table, so it is safe to rerun. Geolocation is reduced to one row per zip code prefix (average position, most common city and state).

## Gold (Spark + Iceberg)

Three jobs in `spark/jobs/`, one day per run. Each one finds the orders that changed on that day in silver, takes their purchase dates, rebuilds those dates completely and replaces only them. Rerunning a day gives the same result.

| Job | Table | One row per |
|---|---|---|
| `gold_fct_orders.py` | `gold.fct_orders` | order |
| `gold_daily_sales_by_state.py` | `gold.daily_sales_by_state` | purchase date + customer state |
| `gold_daily_sales_by_category.py` | `gold.daily_sales_by_category` | purchase date + product category (English) |

Canceled and unavailable orders are kept: they count in `orders` and `canceled_orders`, and their amount goes to `lost_revenue` instead of `revenue`. Products with no category are grouped under `unknown`. Run `gold_fct_orders.py` first, because the state job reads it.

Each job runs the Great Expectations checks from `quality_checks.py` before writing. If one fails, the job stops and nothing is written.

Run:

```
MSYS_NO_PATHCONV=1 docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/<job>.py <day>
```