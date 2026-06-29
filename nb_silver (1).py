# Databricks notebook source
# Read Bronze Table
df_silver = spark.table("loan_project.bronze_application")
Remove Duplicates
df_silver = df_silver.dropDuplicates(["SK_ID_CURR"])
Fill Null Values
from pyspark.sql.functions import col

df_silver = (
    df_silver
        .fillna({
            "AMT_INCOME_TOTAL": 0,
            "AMT_CREDIT": 0,
            "AMT_ANNUITY": 0,
            "AMT_GOODS_PRICE": 0,
            "CNT_CHILDREN": 0
        })
)

# Create Derived Columns
from pyspark.sql.functions import round

df_silver = (
    df_silver
        .withColumn(
            "Credit_Income_Ratio",
            round(
                col("AMT_CREDIT") /
                col("AMT_INCOME_TOTAL"), 2
            )
        )
)
# Convert Age to Years
df_silver = df_silver.withColumn(
    "Age_Years",
    (-col("DAYS_BIRTH") / 365).cast("int")
)
#Convert Employment Days to Years
df_silver = df_silver.withColumn(
    "Employment_Years",
    (-col("DAYS_EMPLOYED") / 365).cast("int")
)
# Save Silver Table
(df_silver.write
          .format("delta")
          .mode("overwrite")
          .saveAsTable("loan_project.silver_application"))
Verify
spark.table("loan_project.silver_application").show(5)