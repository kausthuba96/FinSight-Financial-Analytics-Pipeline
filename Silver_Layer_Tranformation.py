# Databricks notebook source
from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

df_timesheet = spark.read.table("financial_analytics.bronze.employee_timesheet")

df_timesheet.display()

# COMMAND ----------

df_timesheet = df_timesheet.withColumn("work_date", col("work_date").cast(DateType()))\
    .withColumn("hours", col("hours").cast(DecimalType(10,1)))\
    .withColumn("submitted_date", col("submitted_date").cast(DateType()))
df_timesheet.display()

# COMMAND ----------

df_timesheet.write.format("delta")\
    .mode("overwrite")\
    .saveAsTable("financial_analytics.silver.silver_employee_timesheet")

# COMMAND ----------

df_budget = spark.read.table("financial_analytics.bronze.budget")

df_budget.display()

# COMMAND ----------

df_budget = df_budget.withColumn("fiscal_year", col("fiscal_year").cast(IntegerType()))\
    .withColumn("budget_labor", col("budget_labor").cast(DecimalType(10,2)))\
    .withColumn("budget_travel", col("budget_travel").cast(DecimalType(10,2)))\
    .withColumn("budget_vendor", col("budget_vendor").cast(DecimalType(10,2)))\
    .withColumn("budget_other", col("budget_other").cast(DecimalType(10,2)))\
    .withColumn("total_budget", col("total_budget").cast(DecimalType(10,2)))

df_budget.display()

# COMMAND ----------

df_budget.write.format("delta")\
    .mode("overwrite")\
    .saveAsTable("financial_analytics.silver.silver_budget")

# COMMAND ----------

df_fpa = spark.read.table("financial_analytics.bronze.fpa")

df_fpa.display()

# COMMAND ----------

df_fpa = df_fpa.withColumn("transaction_date", col("transaction_date").cast(DateType()))\
    .withColumn("amount", col("amount").cast(DecimalType(10,2)))\
    .fillna(value='Unknown', subset = ["vendor_id"])

df_fpa.display()

# COMMAND ----------

df_fpa.write.format("delta")\
    .mode("overwrite")\
    .saveAsTable("financial_analytics.silver.silver_fpa")

# COMMAND ----------

df_project_management = spark.read.table("financial_analytics.bronze.project_management")

df_project_management.display()

# COMMAND ----------

df_project_management = df_project_management.withColumn("engineering_start_date", col("engineering_start_date").cast(DateType()))\
    .withColumn("engineering_end_date", col("engineering_end_date").cast(DateType()))\
    .withColumn("testing_start_date", col("fat_start_date").cast(DateType()))\
    .withColumn("fat_end_date", col("fat_end_date").cast(DateType()))\
    .withColumn("production_start_date", col("sat_start_date").cast(DateType()))\
    .withColumn("sat_end_date", col("sat_end_date").cast(DateType()))\
    .withColumn("cutover_date", col("cutover_date").cast(DateType()))\
    .withColumn("actual_end_date", col("actual_end_date").cast(DateType()))

df_project_management.display()

# COMMAND ----------

df_project_management.write.format("delta")\
    .mode("overwrite")\
    .saveAsTable("financial_analytics.silver.silver_project_management")

# COMMAND ----------

df = spark.read.table("financial_analytics.bronze.employee_cost")

df.display()

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS financial_analytics.silver.scd_type_2_employee_cost

# COMMAND ----------

from delta.tables import DeltaTable

df = spark.sql('''CREATE TABLE IF NOT EXISTS financial_analytics.silver.scd_type_2_employee_cost (
                `employee_id` STRING,
                `employee_name` STRING,
                `department` STRING,
                `job_title` STRING,
                `cost_rate` DECIMAL(10,2),
                `currency` STRING,
                `_rescued_data` STRING,
                `_source_name` STRING,
                `_source_file` STRING,
                `_ingested_at` TIMESTAMP,
                `_ingestion_date` DATE,
                `_ingestion_run_id` STRING,
                `effective_start_date` TIMESTAMP,
                `effective_end_date` TIMESTAMP,
                `is_flag` BOOLEAN)
                ''')

# COMMAND ----------

# DBTITLE 1,SCD Type 2 merge for employee cost
from pyspark.sql.window import Window

df_input = spark.read.table("financial_analytics.bronze.employee_cost")
df_input = df_input.withColumn("_rn", row_number().over(Window.partitionBy("employee_id").orderBy(col("_ingested_at").desc())))\
    .filter(col("_rn") == 1).drop("_rn")\
    .withColumn("cost_rate", col("cost_rate").cast(DecimalType(10,2)))

dt = DeltaTable.forName(spark, "financial_analytics.silver.scd_type_2_employee_cost")

dt.alias("df")\
    .merge(
        source = df_input.alias("s"),
        condition = "df.employee_id = s.employee_id AND df.effective_end_date IS NULL AND df.is_flag is True"
    )\
    .whenMatchedUpdate(
        set = {
            "df.effective_end_date" : current_timestamp(),
            "df.is_flag" : "false"
        }
    )\
    .execute()

df_input = df_input.withColumn("effective_start_date", current_timestamp())\
    .withColumn("effective_end_date", lit(None).cast(TimestampType()))\
    .withColumn("is_flag", lit(True))

df_input.write.mode("append")\
    .saveAsTable("financial_analytics.silver.scd_type_2_employee_cost")

# COMMAND ----------

print(df_input.count())

# COMMAND ----------

df_output = spark.read.table("financial_analytics.silver.scd_type_2_employee_cost")

df_output.display()

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTENDED financial_analytics.silver.silver_fpa;