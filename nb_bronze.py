# Databricks notebook source
df_bronze = (
    spark.read
         .format("com.crealytics.spark.excel")
         .option("header", "true")
         .option("inferSchema", "true")
         .load("/FileStore/application_test.xlsx")
)
#Add Ingestion Metadata
from pyspark.sql.functions import current_timestamp, input_file_name

df_bronze = (
    df_bronze
        .withColumn("ingestion_time", current_timestamp())
        .withColumn("source_file", input_file_name())
)
#Save Bronze Table
(df_bronze.write
          .format("delta")
          .mode("overwrite")
          .saveAsTable("loan_project.bronze_application"))
# Verify
spark.table("loan_project.bronze_application").show(5)