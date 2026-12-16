# Databricks notebook source
import os
import zipfile

BASE = "/Volumes/workspace/forecast/raw"

with zipfile.ZipFile(f"{BASE}/upload_bronze.zip") as z:
    names = z.namelist()
    print("entries:", len(names), names[:3])
    for n in names:
        if n.endswith("/") or n.endswith("\\"):
            continue  # 폴더 항목은 건너뜀
        dest = os.path.join(BASE, n.replace("\\", "/"))
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        with z.open(n) as src, open(dest, "wb") as out:
            out.write(src.read())

for d in ["fcst_land", "asos_hourly"]:
    n = sum(len(files) for _, _, files in os.walk(f"{BASE}/{d}"))
    print(d, n)

# COMMAND ----------

raw = spark.read.json("/Volumes/workspace/forecast/raw/asos_hourly")
raw.printSchema()
print("rows:", raw.count())
print("stations:", raw.select("stn").distinct().count())

# COMMAND ----------

from pyspark.sql import functions as F

hourly = (
    raw.select("stn", F.explode("response.body.items.item").alias("r"))
       .select("stn", "r.tm", "r.rn", "r.ta", "r.rnQcflg")
)
print("hourly rows:", hourly.count())
display(hourly.limit(5))

# COMMAND ----------

rn_kind = (
    F.when(F.col("rn").isNull() | (F.col("rn") == ""), "빈값")
     .when(F.col("rn") == "0.0", "0.0")
     .otherwise("양수")
)
(hourly.withColumn("rn_kind", rn_kind)
       .groupBy("rn_kind", "rnQcflg").count()
       .orderBy("rn_kind", "rnQcflg")
       .show())

# COMMAND ----------

f9 = hourly.filter(
    (F.col("rnQcflg") == "9") & (F.col("rn").isNull() | (F.col("rn") == ""))
)
print("시각별")
f9.groupBy(F.substring("tm", 12, 2).alias("hh")).count().orderBy("hh").show(24)
print("지점별 상위 10")
f9.groupBy("stn").count().orderBy(F.desc("count")).show(10)

# COMMAND ----------

h = (
    raw.select("stn", F.explode("response.body.items.item").alias("r"))
       .select("r.rn", "r.rnQcflg", F.expr("try_cast(r.hm as double)").alias("hm"))
)
(h.withColumn("rn_kind", rn_kind)
  .groupBy("rn_kind", "rnQcflg")
  .agg(
      F.count("*").alias("n"),
      F.round(F.avg("hm"), 1).alias("avg_hm"),
      F.round(F.avg((F.col("hm") >= 90).cast("int")) * 100, 1).alias("pct_hm90"),
  )
  .orderBy("rn_kind", "rnQcflg")
  .show())


# COMMAND ----------

