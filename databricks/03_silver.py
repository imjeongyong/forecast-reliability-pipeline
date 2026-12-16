# Databricks notebook source
from pyspark.sql import functions as F

b = spark.table("workspace.forecast.bronze_asos_hourly")

silver_asos = (
    b.select("stn", F.explode("response.body.items.item").alias("r"))
    .select(
        "stn",
        F.expr("cast(try_to_timestamp(r.tm, 'yyyy-MM-dd HH:mm') as timestamp_ntz)").alias("tm"),
        F.expr("try_cast(r.rn as double)").alias("rn_mm"),
        (F.col("r.rn") == "0.0").alias("rn_trace"),
        (F.col("r.rnQcflg") == "9").alias("rn_flag9"),
        F.expr("try_cast(r.ta as double)").alias("ta"),
        F.expr("try_cast(r.hm as double)").alias("hm"),
    )
)
(silver_asos.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.silver_asos_hourly"))

s = spark.table("workspace.forecast.silver_asos_hourly")
print("rows:", s.count())
print("null tm:", s.filter("tm is null").count())
print("dup keys:", s.groupBy("stn", "tm").count().filter("count > 1").count())
print("rn_trace:", s.filter("rn_trace").count())
print("rn_flag9:", s.filter("rn_flag9").count())
display(s.limit(5))

# COMMAND ----------

fb = spark.table("workspace.forecast.bronze_fcst_land")

silver_fcst = (
    fb.select(
        "reg_id",
        F.expr("cast(try_to_timestamp(tm_fc, 'yyyyMMddHHmm') as timestamp_ntz)").alias("tm_fc"),
        F.expr("cast(try_to_timestamp(tm_ef, 'yyyyMMddHHmm') as timestamp_ntz)").alias("tm_ef"),
        "mod",
        F.expr("try_cast(ne as int)").alias("ne"),
        F.expr("nullif(try_cast(ta as int), -99)").alias("ta"),
        F.expr("try_cast(st as int)").alias("pop"),
        "sky",
        F.expr("try_cast(prep as int)").alias("prep"),
        F.regexp_replace("wf", '^"|"$', "").alias("wf"),
    )
    .withColumn("lead_days", F.datediff(F.to_date("tm_ef"), F.to_date("tm_fc")))
)
(silver_fcst.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.silver_fcst_land"))

f = spark.table("workspace.forecast.silver_fcst_land")
print("rows:", f.count())
print("null tm:", f.filter("tm_fc is null or tm_ef is null").count())
print("dup keys:", f.groupBy("reg_id", "tm_fc", "tm_ef").count().filter("count > 1").count())
print("days not 3 issues:",
      f.groupBy("reg_id", F.to_date("tm_fc").alias("d"))
       .agg(F.countDistinct("tm_fc").alias("n"))
       .filter("n != 3").count())
display(f.groupBy(F.hour("tm_fc").alias("fc_hour"), "lead_days").count().orderBy("fc_hour", "lead_days"))

# COMMAND ----------

s = spark.table("workspace.forecast.silver_asos_hourly")

asos_half = (
    s.withColumn("ts", F.col("tm") - F.expr("INTERVAL 1 HOUR"))
    .withColumn("tm_ef", F.expr(
        "make_timestamp_ntz(year(ts), month(ts), day(ts), if(hour(ts) < 12, 0, 12), 0, 0)"))
    .groupBy("stn", "tm_ef")
    .agg(
        F.count("*").alias("n_hours"),
        F.max(F.when(F.col("rn_mm") > 0, 1).otherwise(0)).alias("rain_pos"),
        F.max(F.when(F.col("rn_mm").isNotNull(), 1).otherwise(0)).alias("rain_rec"),
        F.sum("rn_mm").alias("rn_sum"),
        F.sum(F.when(F.col("rn_flag9"), 1).otherwise(0)).alias("flag9_hours"),
    )
)
(asos_half.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.silver_asos_halfday"))

h = spark.table("workspace.forecast.silver_asos_halfday")
print("rows:", h.count())
display(h.groupBy("n_hours").count().orderBy("n_hours"))
display(h.filter("n_hours = 12").agg(
    F.avg("rain_pos").alias("pct_rain_pos"),
    F.avg("rain_rec").alias("pct_rain_rec")))

# COMMAND ----------

