# Databricks notebook source
from pyspark.sql.functions import *
spark.conf.set("spark.sql.ansi.enabled", "false")

# COMMAND ----------

orders = spark.table("adventureworks.gold.fact_sales")
kpi_daily =(
    orders.groupBy(col("order_date"))
    .agg(
        sum("line_total").alias("gross_sales"),
        countDistinct("order_id").alias("orders"),
        countDistinct("customer_id").alias("customers")
    )
    .withColumn("aov", col("gross_sales")/col("orders"))
)
kpi_daily.write.format("delta").mode("overwrite").saveAsTable("adventureworks.gold.kpi_daily")

# COMMAND ----------

