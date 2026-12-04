"""Databricks medallion pipeline: raw JSON -> deduplicated Delta -> Parquet aggregates."""
from __future__ import annotations

import os
from pyspark.sql import SparkSession, functions as F, Window

RAW_PATH = os.environ["LAKEHOUSE_RAW_PATH"]
BRONZE_PATH = os.environ["LAKEHOUSE_BRONZE_PATH"]
SILVER_PATH = os.environ["LAKEHOUSE_SILVER_PATH"]
GOLD_PATH = os.environ["LAKEHOUSE_GOLD_PATH"]
TABLEAU_EXPORT_PATH = os.environ.get("TABLEAU_EXPORT_PATH", "")


def main():
    spark = SparkSession.builder.appName("azure-event-lakehouse-medallion").getOrCreate()
    raw = spark.read.json(RAW_PATH)
    bronze = raw.withColumn("ingested_at", F.current_timestamp())
    bronze.write.format("delta").mode("append").save(BRONZE_PATH)

    required = {"event_id", "event_time", "source"}
    missing = required - set(raw.columns)
    if missing:
        raise ValueError(f"Raw events missing fields: {sorted(missing)}")
    window = Window.partitionBy("event_id").orderBy(F.col("event_time").desc())
    silver = (
        raw.withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("row_number", F.row_number().over(window))
        .where(F.col("row_number") == 1)
        .drop("row_number")
        .withColumn("event_date", F.to_date("event_time"))
    )
    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(SILVER_PATH)

    gold = silver.groupBy("event_date", "source").agg(
        F.countDistinct("event_id").alias("event_count")
    )
    gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(GOLD_PATH)
    if TABLEAU_EXPORT_PATH:
        gold.write.mode("overwrite").parquet(TABLEAU_EXPORT_PATH)
    spark.stop()


if __name__ == "__main__":
    main()
