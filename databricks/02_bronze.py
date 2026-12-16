# Databricks notebook source
from pyspark.sql import functions as F

BASE = "/Volumes/workspace/forecast/raw"

bronze_asos = (
    spark.read.json(f"{BASE}/asos_hourly")
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)
(bronze_asos.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.bronze_asos_hourly"))

t = spark.table("workspace.forecast.bronze_asos_hourly")
print("rows:", t.count())
display(t.select("stn", "_source_file", "_ingested_at").limit(3))

# COMMAND ----------

import os, gzip

reg_dir = "/Volumes/workspace/forecast/raw/fcst_land/reg=11B10101"
fname = os.listdir(reg_dir)[0]
print("file:", fname)

with gzip.open(f"{reg_dir}/{fname}", "rb") as f:
    text = f.read().decode("euc-kr")

lines = text.splitlines()
print("lines:", len(lines))
print("--- 앞 6줄 ---")
for l in lines[:6]:
    print(l[:120])
print("--- 끝 3줄 ---")
for l in lines[-3:]:
    print(l[:120])

# COMMAND ----------

for l in lines:
    if l.startswith("#"):
        print(l[:100])

# COMMAND ----------

cols = ["reg_id", "tm_fc", "tm_ef", "mod", "ne", "stn", "c", "man_id", "man_fc",
        "w1", "t", "w2", "ta", "st", "sky", "prep", "wf"]
DROP = {"man_id", "man_fc"}

raw_fl = (
    spark.read
    .option("encoding", "EUC-KR")
    .option("comment", "#")
    .option("sep", "\u0001")
    .option("quote", "")
    .csv(f"{BASE}/fcst_land")
)

parts = F.split(F.col("_c0"), r"\s+", 17)
bronze_fl = raw_fl.select(
    *[parts[i].alias(c) for i, c in enumerate(cols) if c not in DROP],
    F.size(parts).alias("_n_parts"),
    F.col("_metadata.file_path").alias("_source_file"),
    F.current_timestamp().alias("_ingested_at"),
)
(bronze_fl.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.bronze_fcst_land"))

t2 = spark.table("workspace.forecast.bronze_fcst_land")
print("rows:", t2.count())
print("regs:", t2.select("reg_id").distinct().count())
print("bad parts:", t2.filter("_n_parts != 17").count())
display(t2.drop("_source_file", "_ingested_at").limit(5))

# COMMAND ----------

