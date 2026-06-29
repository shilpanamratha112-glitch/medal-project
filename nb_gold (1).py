# Databricks notebook source
##Total Credit by Income Type
from pyspark.sql.functions import sum

gold_income = (
    spark.table("loan_project.silver_application")
         .groupBy("NAME_INCOME_TYPE")
         .agg(
             sum("AMT_CREDIT").alias("Total_Credit"),
             sum("AMT_INCOME_TOTAL").alias("Total_Income")
         )
)
#Save Table
(gold_income.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable("loan_project.gold_income_summary"))
Average Credit by Education Type
from pyspark.sql.functions import avg

gold_education = (
    spark.table("loan_project.silver_application")
         .groupBy("NAME_EDUCATION_TYPE")
         .agg(
             avg("AMT_CREDIT").alias("Avg_Credit")
         )
)
#Save Table
(gold_education.write
               .format("delta")
               .mode("overwrite")
               .saveAsTable("loan_project.gold_education_summary"))
Credit Distribution by Gender
gold_gender = (
    spark.table("loan_project.silver_application")
         .groupBy("CODE_GENDER")
         .agg(
             sum("AMT_CREDIT").alias("Total_Credit")
         )
)
# Save Table
(gold_gender.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable("loan_project.gold_gender_summary"))
Incremental Daily Ingestion
new_df = (
    spark.read
         .format("com.crealytics.spark.excel")
         .option("header", "true")
         .option("inferSchema", "true")
         .load("/FileStore/new_application.xlsx")
)

from pyspark.sql.functions import current_timestamp

new_df = (
    new_df
        .withColumn("ingestion_time", current_timestamp())
)

(new_df.write
       .format("delta")
       .mode("append")
       .saveAsTable("loan_project.bronze_application"))
