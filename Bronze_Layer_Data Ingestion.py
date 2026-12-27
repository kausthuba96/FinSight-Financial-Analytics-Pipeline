# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from pyspark.sql.types import *
from pyspark.sql import functions as F
from uuid import uuid4

# COMMAND ----------


def ingest_source(source_folder):

    source_path = f"abfss://bronze@dlfiscalyeardev01.dfs.core.windows.net/{source_folder}//"
    schema_location = f"abfss://dbdatabricksmeta@dlfiscalyeardev01.dfs.core.windows.net/schemas/{source_folder}/"
    checkpoint_location = f"abfss://dbdatabricksmeta@dlfiscalyeardev01.dfs.core.windows.net/checkpoints/{source_folder}/"
    target_path = f"financial_analytics.bronze.{source_folder}"
    run_id = str(uuid4())
    df = spark.readStream\
        .format("cloudFiles")\
        .option("cloudFiles.format", "csv")\
        .option("cloudFiles.schemaLocation", schema_location)\
        .option("cloudFiles.includeExistingFiles", "true")\
        .option("header", "true")\
        .option("inferSchema", "true")\
        .load(source_path)
    df_audited = (
        df.withColumn("_source_name", F.lit(source_folder))
        .withColumn("_source_file",F.col("_metadata.file_path"))
        .withColumn("_ingested_at",F.current_timestamp())
        .withColumn("_ingestion_date",F.current_date())
        .withColumn("_ingestion_run_id",F.lit(run_id))
        )
    df_output = (
        df_audited.writeStream\
            .format("delta")\
            .outputMode("append")\
            .option("checkpointLocation", checkpoint_location)\
            .trigger(once=True)
            .toTable(target_path)
    )

    df_output.awaitTermination()

    print(
        f"Completed: {source_folder} -> {target_path}"
    )

source_folders = [
    "FPA",
    "employee_timesheet",
    "budget",
    "employee_cost",
    "project_management"
]

for source_folder in source_folders:
    ingest_source(source_folder)

print("All datasource ingestion completed.")
