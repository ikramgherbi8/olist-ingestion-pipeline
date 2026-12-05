# olist-ingestion-pipeline

Automated, incremental lakehouse ingestion: Airflow, NiFi, HDFS, Spark, Iceberg, Great Expectations

## Overview

A replayer simulates a source system that delivers Olist e-commerce data one day at a time. Each day is validated, then ingested into a lakehouse. Everything runs locally with Docker Compose.

Planned flow: replayer, Airflow FileSensor, Python validation (with quarantine), NiFi, HDFS bronze (append-only), Spark + Iceberg silver (incremental, with Great Expectations checks), incremental gold. Hive Metastore is the catalog.

## Status

Done: Docker Compose base (HDFS, Hive Metastore, Spark, NiFi, Airflow), replayer, validation, Airflow DAG for validation.

In progress: NiFi flow from validated files to HDFS bronze.

Next: Spark + Iceberg silver, gold layer, full backfill.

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

The Airflow DAG `olist_validate_day` runs once per day. A sensor waits for the day's reviews file to appear, then runs the validation for that day.
