# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver — Clean & sessionise taps into journeys (Delta + MERGE)
# MAGIC Deduplicate, type and validate Bronze taps, then **sessionise** consecutive
# MAGIC taps per card into journeys (tap-on matched to the next tap-off). Incomplete
# MAGIC journeys are flagged, not dropped. Upserts into Silver with **Delta MERGE**
# MAGIC so re-runs are idempotent.

# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

# COMMAND ----------

clean = (spark.table("opal.bronze_opal_taps")
         .dropDuplicates(["tap_id"])
         .withColumn("event_time", F.to_timestamp("event_time"))
         .withColumn("fare_amount",
                     F.when(F.col("fare_amount") == "", None)
                      .otherwise(F.col("fare_amount").cast("double")))
         .filter(F.col("card_id").isNotNull()
                 & F.col("event_time").isNotNull()
                 & F.col("event_type").isin("TAP_ON", "TAP_OFF")))

# COMMAND ----------

# MAGIC %md ### Sessionisation — window per card ordered by time

# COMMAND ----------

w = Window.partitionBy("card_id").orderBy("event_time")
seq = (clean
       .withColumn("next_type", F.lead("event_type").over(w))
       .withColumn("next_station", F.lead("station_id").over(w))
       .withColumn("next_time", F.lead("event_time").over(w))
       .withColumn("next_fare", F.lead("fare_amount").over(w)))

journeys = (seq.filter(F.col("event_type") == "TAP_ON")
            .withColumn("journey_id", F.concat_ws("_", "card_id",
                        F.date_format("event_time", "yyyyMMddHHmmss")))
            .withColumn("is_complete",
                        (F.col("next_type") == "TAP_OFF") & F.col("next_time").isNotNull())
            .withColumn("board_station", F.col("station_id"))
            .withColumn("alight_station", F.when(F.col("is_complete"), F.col("next_station")))
            .withColumn("start_time", F.col("event_time"))
            .withColumn("end_time", F.when(F.col("is_complete"), F.col("next_time")))
            .withColumn("duration_min",
                        F.when(F.col("is_complete"),
                               F.round((F.col("next_time").cast("long")
                                        - F.col("event_time").cast("long")) / 60.0, 1)))
            .withColumn("fare_amount", F.when(F.col("is_complete"), F.col("next_fare")))
            .withColumn("journey_date", F.to_date("start_time"))
            .withColumn("hour", F.hour("start_time"))
            .withColumn("is_peak", F.col("hour").isin(7, 8, 9, 16, 17, 18))
            .select("journey_id", "card_id", "mode", "board_station", "alight_station",
                    "start_time", "end_time", "journey_date", "hour", "is_peak",
                    "duration_min", "fare_amount", "is_complete"))

# enrich with station reference
st = (spark.table("opal.bronze_stations")
      .select(F.col("station_id").alias("board_station"),
              F.col("station_name").alias("board_name"),
              F.col("region").alias("board_region")))
journeys = journeys.join(st, "board_station", "left")

# COMMAND ----------

# MAGIC %md ### Idempotent upsert into Silver (Delta MERGE)

# COMMAND ----------

if not spark.catalog.tableExists("opal.silver_journeys"):
    (journeys.write.format("delta").partitionBy("journey_date")
     .saveAsTable("opal.silver_journeys"))
else:
    tgt = DeltaTable.forName(spark, "opal.silver_journeys")
    (tgt.alias("t").merge(journeys.alias("s"), "t.journey_id = s.journey_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

spark.sql("OPTIMIZE opal.silver_journeys")
print("Silver journeys:", spark.table("opal.silver_journeys").count())
