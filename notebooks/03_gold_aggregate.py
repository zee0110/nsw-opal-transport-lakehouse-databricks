# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold — Patronage & journey marts (Delta)
# MAGIC Build analytics-ready Gold tables consumed by Power BI / dashboards.
# MAGIC Each is a managed Delta table; partition or Z-ORDER large marts for query
# MAGIC performance.

# COMMAND ----------

from pyspark.sql import functions as F

j = spark.table("opal.silver_journeys")
comp = j.filter("is_complete")

# COMMAND ----------

(j.groupBy("journey_date", "mode")
  .agg(F.count("*").alias("journeys"),
       F.countDistinct("card_id").alias("unique_cards"))
  .write.format("delta").mode("overwrite").partitionBy("journey_date")
  .saveAsTable("opal.gold_daily_patronage_by_mode"))

(j.groupBy("board_station", "board_name", "board_region", "mode")
  .agg(F.count("*").alias("boardings"))
  .write.format("delta").mode("overwrite").saveAsTable("opal.gold_station_patronage"))

(comp.groupBy("mode")
  .agg(F.count("*").alias("journeys"),
       F.round(F.avg("duration_min"), 1).alias("avg_duration_min"),
       F.round(F.avg("fare_amount"), 2).alias("avg_fare_aud"),
       F.round(F.sum("fare_amount"), 0).alias("total_revenue_aud"))
  .write.format("delta").mode("overwrite").saveAsTable("opal.gold_journey_stats_by_mode"))

(j.groupBy("mode", "is_peak").agg(F.count("*").alias("journeys"))
  .write.format("delta").mode("overwrite").saveAsTable("opal.gold_peak_vs_offpeak"))

(comp.groupBy("board_station", "alight_station").agg(F.count("*").alias("journeys"))
  .orderBy(F.desc("journeys")).limit(25)
  .write.format("delta").mode("overwrite").saveAsTable("opal.gold_top_od_pairs"))

# COMMAND ----------

# Performance: Z-ORDER the big station mart on the common filter column.
spark.sql("OPTIMIZE opal.gold_station_patronage ZORDER BY (mode)")
display(spark.table("opal.gold_journey_stats_by_mode").orderBy(F.desc("journeys")))
