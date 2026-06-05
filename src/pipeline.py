"""
pipeline.py  —  NSW Opal Transport Lakehouse (medallion: bronze -> silver -> gold)
----------------------------------------------------------------------------------
A PySpark data-engineering pipeline that ingests raw Opal tap events, cleans and
sessionises them into journeys, and builds analytics-ready patronage marts.

WRITE FORMAT
  Locally this writes Parquet (so it runs with no cloud account).
  On Azure Databricks set WRITE_FORMAT=delta and the same code writes Delta Lake
  tables (the Databricks runtime ships Delta, so no extra setup is needed there).

Run locally:
    python src/pipeline.py
Run on Databricks:
    WRITE_FORMAT=delta  (and point LAKE_ROOT at DBFS / ADLS, e.g. abfss://...)

Layers
  Bronze : raw events, typed, with ingest metadata               (append-friendly)
  Silver : deduplicated, cleaned, station-enriched JOURNEYS       (sessionised taps)
  Gold   : patronage & journey marts for BI / analytics
"""
import os
from pyspark.sql import SparkSession, functions as F, Window
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType)

LAKE_ROOT = os.environ.get("LAKE_ROOT", "data/lake")
RAW_ROOT = os.environ.get("RAW_ROOT", "data/raw")
WRITE_FORMAT = os.environ.get("WRITE_FORMAT", "parquet")   # "delta" on Databricks


def spark_session():
    builder = (SparkSession.builder
               .appName("nsw-opal-lakehouse")
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.sql.session.timeZone", "Australia/Sydney"))
    # On Databricks Delta is built in. When running Delta off-Databricks you would
    # add the delta-spark package/extensions here; locally we use Parquet.
    return builder.getOrCreate()


def write(df, layer, name, partition_by=None):
    path = f"{LAKE_ROOT}/{layer}/{name}"
    w = df.write.format(WRITE_FORMAT).mode("overwrite")
    if partition_by:
        w = w.partitionBy(partition_by)
    w.save(path)
    return path


# ---------------------------------------------------------------- BRONZE
def build_bronze(spark):
    tap_schema = StructType([
        StructField("tap_id", IntegerType(), True),
        StructField("card_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("mode", StringType(), True),
        StructField("station_id", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("fare_amount", StringType(), True),
    ])
    taps = (spark.read.option("header", True).schema(tap_schema)
            .csv(f"{RAW_ROOT}/opal_taps.csv")
            .withColumn("ingest_ts", F.current_timestamp())
            .withColumn("source_file", F.lit("opal_taps.csv")))
    stations = (spark.read.option("header", True).option("inferSchema", True)
                .csv(f"{RAW_ROOT}/stations.csv"))
    write(taps, "bronze", "opal_taps")
    write(stations, "bronze", "stations")
    print(f"[bronze] taps={taps.count():,}  stations={stations.count()}")
    return taps, stations


# ---------------------------------------------------------------- SILVER
def build_silver(spark, taps, stations):
    # 1) clean & type
    clean = (taps
             .dropDuplicates(["tap_id"])
             .withColumn("event_time", F.to_timestamp("event_time"))
             .withColumn("fare_amount",
                         F.when(F.col("fare_amount") == "", None)
                          .otherwise(F.col("fare_amount").cast("double")))
             .filter(F.col("card_id").isNotNull()
                     & F.col("event_time").isNotNull()
                     & F.col("event_type").isin("TAP_ON", "TAP_OFF")))

    # 2) sessionise: pair each tap with the NEXT event for the same card (by time)
    w = Window.partitionBy("card_id").orderBy("event_time")
    seq = (clean
           .withColumn("next_type", F.lead("event_type").over(w))
           .withColumn("next_station", F.lead("station_id").over(w))
           .withColumn("next_time", F.lead("event_time").over(w))
           .withColumn("next_fare", F.lead("fare_amount").over(w))
           .withColumn("next_mode", F.lead("mode").over(w)))

    # 3) a journey starts on a TAP_ON; complete if the next event is a TAP_OFF
    journeys = (seq.filter(F.col("event_type") == "TAP_ON")
                .withColumn("is_complete",
                            (F.col("next_type") == "TAP_OFF") & F.col("next_time").isNotNull())
                .withColumn("board_station", F.col("station_id"))
                .withColumn("alight_station",
                            F.when(F.col("is_complete"), F.col("next_station")))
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
                .select("card_id", "mode", "board_station", "alight_station",
                        "start_time", "end_time", "journey_date", "hour", "is_peak",
                        "duration_min", "fare_amount", "is_complete"))

    # 4) enrich with station names/regions (board side)
    st = stations.select(F.col("station_id").alias("board_station"),
                         F.col("station_name").alias("board_name"),
                         F.col("region").alias("board_region"))
    journeys = journeys.join(st, "board_station", "left")

    write(journeys, "silver", "journeys", partition_by="journey_date")
    total = journeys.count()
    complete = journeys.filter("is_complete").count()
    print(f"[silver] journeys={total:,}  complete={complete:,} "
          f"({100*complete/total:.1f}%)  incomplete flagged={total-complete:,}")
    return journeys


# ---------------------------------------------------------------- GOLD
def build_gold(spark, journeys):
    comp = journeys.filter("is_complete")

    daily_patronage = (journeys.groupBy("journey_date", "mode")
                       .agg(F.count("*").alias("journeys"),
                            F.countDistinct("card_id").alias("unique_cards")))
    write(daily_patronage, "gold", "daily_patronage_by_mode", partition_by="journey_date")

    station_patronage = (journeys.groupBy("board_station", "board_name", "board_region", "mode")
                         .agg(F.count("*").alias("boardings"))
                         .orderBy(F.desc("boardings")))
    write(station_patronage, "gold", "station_patronage")

    journey_stats = (comp.groupBy("mode")
                     .agg(F.count("*").alias("journeys"),
                          F.round(F.avg("duration_min"), 1).alias("avg_duration_min"),
                          F.round(F.avg("fare_amount"), 2).alias("avg_fare_aud"),
                          F.round(F.sum("fare_amount"), 0).alias("total_revenue_aud")))
    write(journey_stats, "gold", "journey_stats_by_mode")

    peak = (journeys.groupBy("mode", "is_peak")
            .agg(F.count("*").alias("journeys")))
    write(peak, "gold", "peak_vs_offpeak")

    od = (comp.groupBy("board_station", "alight_station")
          .agg(F.count("*").alias("journeys"))
          .orderBy(F.desc("journeys")).limit(25))
    write(od, "gold", "top_od_pairs")

    print("[gold] wrote: daily_patronage_by_mode, station_patronage, "
          "journey_stats_by_mode, peak_vs_offpeak, top_od_pairs")
    print("\nJourney stats by mode:")
    journey_stats.orderBy(F.desc("journeys")).show(truncate=False)
    return journey_stats


def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    print(f"Write format: {WRITE_FORMAT}  |  lake root: {LAKE_ROOT}\n")
    taps, stations = build_bronze(spark)
    journeys = build_silver(spark, taps, stations)
    build_gold(spark, journeys)
    print("\nPipeline complete.")
    spark.stop()


if __name__ == "__main__":
    main()
