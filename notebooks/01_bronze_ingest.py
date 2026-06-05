# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — Raw Opal tap ingest (Delta)
# MAGIC Ingest raw Opal tap events and the station reference into the **Bronze**
# MAGIC layer as Delta tables. On Azure this lands data from ADLS Gen2 and can be
# MAGIC scheduled by Azure Data Factory (see `/conf/adf_pipeline_opal_ingest.json`).
# MAGIC
# MAGIC *Runs on the Databricks runtime, where Delta Lake is built in.*

# COMMAND ----------

dbutils.widgets.text("lake_root", "abfss://lakehouse@<storageacct>.dfs.core.windows.net")
dbutils.widgets.text("raw_root",  "abfss://raw@<storageacct>.dfs.core.windows.net/opal")
LAKE = dbutils.widgets.get("lake_root")
RAW  = dbutils.widgets.get("raw_root")

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# COMMAND ----------

# MAGIC %md ### Schema-on-read (never infer schema for production ingest)

# COMMAND ----------

tap_schema = StructType([
    StructField("tap_id", IntegerType(), True),
    StructField("card_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("mode", StringType(), True),
    StructField("station_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("fare_amount", StringType(), True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Incremental file ingest with Auto Loader
# MAGIC `cloudFiles` (Auto Loader) tracks which files have already been processed,
# MAGIC so this notebook is **idempotent** and only picks up new tap files.

# COMMAND ----------

taps = (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(tap_schema)
        .load(f"{RAW}/taps/")
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("source_file", F.col("_metadata.file_path")))

(taps.writeStream.format("delta")
 .option("checkpointLocation", f"{LAKE}/_checkpoints/bronze_opal_taps")
 .trigger(availableNow=True)
 .toTable("opal.bronze_opal_taps"))

# COMMAND ----------

# Station reference is a small dimension — simple batch overwrite.
stations = (spark.read.option("header", True).option("inferSchema", True)
            .csv(f"{RAW}/stations.csv"))
stations.write.format("delta").mode("overwrite").saveAsTable("opal.bronze_stations")

print("Bronze ingest complete:",
      spark.table("opal.bronze_opal_taps").count(), "taps")
