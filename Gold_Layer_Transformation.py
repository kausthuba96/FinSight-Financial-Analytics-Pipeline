# Databricks notebook source
from pyspark.sql.functions import * 
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC ****
# MAGIC Total_Employee_cost and Total_Hours with Fiscal Quarter

# COMMAND ----------

df_cost = spark.read.table("financial_analytics.silver.scd_type_2_employee_cost")
df_cost.display()

# COMMAND ----------

df_time = spark.read.format("delta")\
    .table("financial_analytics.silver.silver_employee_timesheet")

df_time.display()

# COMMAND ----------

df_time = df_time.withColumn("Fiscal_Quarter", when(date_format(col("work_date"), "MM") >= 10, 'Q1')\
    .when(date_format(col("work_date"), "MM") <= 3, 'Q2')\
    .when(date_format(col("work_date"), "MM") <= 6, 'Q3')\
    .otherwise('Q4'))

df_time.display()

# COMMAND ----------

df_employee_cost = df_cost.join(df_time, df_cost.employee_id == df_time.employee_id, "inner")\
    .groupBy(df_cost.employee_id, df_cost.employee_name, df_cost.department, df_cost.job_title,df_cost._ingestion_date,df_time.Fiscal_Quarter).agg(sum(df_time.hours).cast(DecimalType(10,1)).alias("total_hours"), round(sum(df_time.hours * df_cost.cost_rate).cast(DecimalType(10,2)), 2).alias("total_cost"))\
    .orderBy(df_cost.employee_id.asc(), df_time.Fiscal_Quarter.asc())\
    .drop("_ingestion_date")

df_employee_cost.display()

# COMMAND ----------

df_employee_cost.write.format('delta')\
    .mode("overwrite")\
    .saveAsTable("financial_analytics.gold.gold_employee_cost")

# COMMAND ----------

# MAGIC %md
# MAGIC Project Health Scorecard = Budget Consumed, Variance and Which projects are ON TRACK, WATCH, OVER BUDGET.
# MAGIC
# MAGIC ****
# MAGIC Variance (Total Expense - Total Budget by Project_ID and Fiscal Quarter)

# COMMAND ----------

df_budget = spark.read.table("financial_analytics.silver.silver_budget")

df_budget.display()

# COMMAND ----------

df_fpa = spark.read.table("financial_analytics.silver.silver_fpa")

df_fpa.display()

# COMMAND ----------

df_project_management = spark.read.table("financial_analytics.silver.silver_project_management")

df_project_management.display()

# COMMAND ----------

# DBTITLE 1,Budget vs actual variance
df_variance = df_budget.join(df_fpa, df_budget.project_id == df_fpa.project_id, "inner")\
    .groupBy(df_budget.project_id, df_budget.fiscal_year,df_fpa.fiscal_quarter).agg(round(sum(col("total_budget")),2).alias("Total_Budget"), round(sum(col("amount")),2).alias("Actual_Expense"))\
    .withColumn("Variance", round(col("Actual_Expense") - col("Total_Budget"),2))\
    .withColumn("Variance_Status", when(col("Actual_Expense") > col("Total_Budget"), lit("Positive_Variance"))\
    .otherwise(lit("Negative_Variance")))\
    .withColumn("variance_percentage", round((col("Actual_Expense") - col("Total_Budget"))/col("Total_Budget")*100,2))\
    .withColumn("Budget_Consumed_Percentage", round(col("Actual_Expense")/col("Total_Budget")*100,2))\
    .join(df_project_management, df_budget.project_id == df_project_management.project_id, "inner")\
    .withColumn("status", when(col("Budget_Consumed_Percentage")<= 90, lit("ON TRACK"))\
        .when(col("Budget_Consumed_Percentage")> 90, lit("AT RISK"))\
        .when(col("Budget_Consumed_Percentage")> 100, lit("OVER BUDGET")))\
    .drop(df_project_management.project_id, "_ingested_at", "_ingestion_date", "_ingestion_run_id", "_source_name", "_source_file","_rescued_data")\
    .orderBy(df_budget.fiscal_year.desc(), df_fpa.fiscal_quarter.asc())
df_variance.display()

# COMMAND ----------

df_variance.write.format("delta")\
    .mode("overwrite")\
    .saveAsTable("financial_analytics.gold.gold_variance_table")

# COMMAND ----------

# MAGIC %md
# MAGIC ****
# MAGIC Budget forecast to completion

# COMMAND ----------

df_fpa = spark.read.table("financial_analytics.silver.silver_fpa")\

df_fpa.display()

# COMMAND ----------

from pyspark.sql.window import Window

window_spec = Window.partitionBy("project_id").orderBy("fiscal_quarter").rowsBetween(Window.unboundedPreceding, Window.currentRow)

df_forecast = df_fpa.filter(col("transaction_date") <= current_timestamp())\
    .groupBy("project_id", "fiscal_quarter", "transaction_date").agg(sum("amount").alias("cost_to_date"))\
    .withColumn("cummulative_cost", sum(col("cost_to_date")).over(window_spec))\
    .withColumn("Elapsed_days", datediff(current_timestamp(), col("transaction_date")))

df_forecast.display()

# COMMAND ----------

df_project_management = spark.read.table("financial_analytics.silver.silver_project_management")

df_project_management.display()

# COMMAND ----------

df_budget_forecast = df_forecast.join(df_project_management, df_forecast.project_id == df_project_management.project_id, "inner")\
    .withColumn("Planned_days", datediff(col("cutover_date"), col("engineering_start_date")))\
    .withColumn("projected_total_cost", round((col("cost_to_date"))/(col("Elapsed_days"))*(col("Planned_days")),2))\
    .drop("_ingested_at", "_ingestion_date", "_ingestion_run_id", "_source_name", "_source_file", "_rescued_data", df_project_management.project_id, "Engineering_end_date","fat_start_date","fat_end_date","sat_start_date","sat_end_date","actual_end_date", "project_manager_id", "project_manager_name", "testing_start_date","testing_end_date","production_start_date","production_end_date")\
    .filter(col("project_phase") != "Closed")\
    .orderBy(col("transaction_date").desc())\
    .withColumn("fiscal_quarter", when(date_format(col("transaction_date"), "MM") >= 10, 'Q1')\
    .when(date_format(col("transaction_date"), "MM") <= 3, 'Q2')\
    .when(date_format(col("transaction_date"), "MM") <= 6, 'Q3')\
    .otherwise('Q4'))

df_budget_forecast.display()


# COMMAND ----------

df_budget_forecast.write.format("delta")\
    .mode("append")\
    .saveAsTable("financial_analytics.gold.gold_Budget_forecast")

# COMMAND ----------

# MAGIC %md
# MAGIC Labor cost and utilization detail
# MAGIC
# MAGIC Audience: Analyst
# MAGIC Question: Where is labor cost coming from, and is capacity used well?
# MAGIC Grain: one row per employee per project per fiscal quarter
# MAGIC Columns: hours, cost, average rate, job title, department, and hours against capacity (for example 160 a month) with an under- or over-utilized flag.
# MAGIC Sources: timesheet_cost and the SCD cost table.
# MAGIC This is the drill-down behind any labor number a stakeholder questions, and it uses your SCD2 history so each entry carries the rate valid on its work date.

# COMMAND ----------

df_employee_out = spark.read.table("financial_analytics.silver.silver_employee_timesheet")

df_employee_out.display()

# COMMAND ----------

df_cost_out = spark.read.table("financial_analytics.silver.scd_type_2_employee_cost")

df_cost_out.display()

# COMMAND ----------

df_transform = df_employee_out.join(df_cost_out, df_employee_out.employee_id == df_cost_out.employee_id, "inner")\
    .withColumn("Fiscal_Quarter", when(date_format(col("work_date"), "MM")>= 10, 'Q1')\
        .when(date_format(col("work_date"), "MM")<= 3, 'Q2')\
        .when(date_format(col("work_date"), "MM")<= 6, 'Q3')\
        .otherwise('Q4'))\
    .withColumn("employeee_cost", round(col("hours")*col("cost_rate"),2))\
    .withColumn("average_rate", round(col("employeee_cost")/col("hours"),2))\
    .drop("_ingested_at", "_ingestion_date", "_ingestion_run_id", "_source_name", "_source_file", "_rescued_data", df_cost_out.employee_id, df_cost_out.currency, df_cost_out.effective_start_date, df_cost_out.effective_end_date, df_cost_out.is_flag, df_cost_out._rescued_data)\
    .groupBy("employee_id","employee_name","Fiscal_Quarter","department","job_title")\
    .agg(sum("employeee_cost").alias("total_cost"), sum("hours").alias("total_hours"))\
    .withColumn("average_rate", round(col("total_cost")/col("total_hours"),2))

df_transform.display()

# COMMAND ----------

df_budget_out = spark.read.table("financial_analytics.silver.silver_budget")

df_budget_out.display()

# COMMAND ----------

# MAGIC %md
# MAGIC 5. Data quality and reconciliation summary
# MAGIC
# MAGIC Audience: Analyst
# MAGIC Question: Can we trust this quarter’s numbers?
# MAGIC Grain: one row per check per load
# MAGIC Columns: check name, count of failing rows, and amount affected. Checks to include:
# MAGIC
# MAGIC Timesheet rows with no matching rate or project
# MAGIC FPA rows with no matching project
# MAGIC Spend with no budget row
# MAGIC Amount in pending or rejected status
# MAGIC Labor total in gold vs the sum of entry_cost in silver

# COMMAND ----------

# MAGIC %md
# MAGIC Connection to Snowflake Warehouse 

# COMMAND ----------

sf_options = {
    "sfUrl":       "https://rrmqbpj-sb59690.snowflakecomputing.com",
    "sfUser":      "kausthubavanam",
    "sfPassword":  "Jmkkrv@962005!",
    "sfDatabase":  "FINANCIAL_DB",
    "sfSchema":    "GOLD_LAYER",
    "sfWarehouse": "COMPUTE_WH",
    "sfRole":      "ACCOUNTADMIN"   # optional
}

# COMMAND ----------

df_employee_cost.write\
    .format("snowflake")\
    .options(**sf_options)\
    .mode("overwrite")\
    .option("dbtable", "FINANCIAL_RATIOS")\
    .save()

# COMMAND ----------

df_budget_forecast.write\
    .format("snowflake")\
    .options(**sf_options)\
    .mode("overwrite")\
    .option("dbtable", "BUDGET_FORECAST")\
    .save()
    

# COMMAND ----------

df_variance.write\
    .format("snowflake")\
    .mode("overwrite")\
    .options(**sf_options)\
    .option("dbtable", "PROJECT_VARIANCE")\
    .save()

# COMMAND ----------

df_transform.write\
    .format("snowflake")\
    .mode("overwrite")\
    .options(**sf_options)\
    .option("dbtable", "UTILIZATION_DETAIL")\
    .save()