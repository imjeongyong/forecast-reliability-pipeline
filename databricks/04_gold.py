# Databricks notebook source
from pyspark.sql import functions as F

m = (spark.read
     .option("header", "true")
     .csv("/Volumes/workspace/forecast/raw/reg_stn_map.csv"))
m.printSchema()
print("rows:", m.count())
display(m.limit(5))

# COMMAND ----------

reg_map = m.select("reg_id", "name", F.col("stn_id").cast("int").alias("stn"))
(reg_map.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.silver_reg_stn_map"))

fc = spark.table("workspace.forecast.silver_fcst_land")
ob = spark.table("workspace.forecast.silver_asos_halfday").filter("n_hours = 12")

fact = (
    fc.join(reg_map, "reg_id")
    .join(ob, ["stn", "tm_ef"])
    .select(
        "reg_id", "name", "stn", "tm_fc",
        F.hour("tm_fc").alias("fc_hour"),
        "tm_ef", "lead_days", "pop", "prep",
        F.when(F.col("prep") > 0, 1).otherwise(0).alias("fcst_rain"),
        "rain_pos", "rain_rec", "rn_sum",
    )
)
(fact.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.gold_fcst_obs"))

g = spark.table("workspace.forecast.gold_fcst_obs")
print("rows:", g.count())
print("regs:", g.select("reg_id").distinct().count())
print("tm_ef range:", g.agg(F.min("tm_ef"), F.max("tm_ef")).first())
display(g.limit(5))

# COMMAND ----------

judge = g.filter("(fc_hour = 17 and lead_days between 1 and 3) or (fc_hour = 5 and lead_days = 0)")

def cond_avg(cond_col, target_col):
    return F.round(F.avg(F.when(F.col(cond_col) == 1, F.col(target_col))), 3)

by_lead = (
    judge.groupBy("lead_days", "fc_hour")
    .agg(
        F.count("*").alias("n"),
        F.sum("fcst_rain").alias("n_fcst_rain"),
        cond_avg("fcst_rain", "rain_pos").alias("hit_pos"),
        cond_avg("fcst_rain", "rain_rec").alias("hit_rec"),
        cond_avg("rain_pos", "fcst_rain").alias("pod_pos"),
        cond_avg("rain_rec", "fcst_rain").alias("pod_rec"),
    )
    .orderBy(F.desc("lead_days"))
)
(by_lead.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.gold_reliability_by_lead"))
display(by_lead)

# COMMAND ----------

flow = (
    judge.filter("fc_hour = 17 and lead_days in (1, 3)")
    .groupBy("reg_id", "tm_ef", "rain_pos", "rain_rec")
    .pivot("lead_days", [3, 1])
    .agg(F.first("fcst_rain"))
    .withColumnRenamed("3", "d3_rain")
    .withColumnRenamed("1", "d1_rain")
    .dropna(subset=["d3_rain", "d1_rain"])
)
by_flow = (
    flow.groupBy("d3_rain", "d1_rain")
    .agg(
        F.count("*").alias("n"),
        F.round(F.avg("rain_pos"), 3).alias("p_rain_pos"),
        F.round(F.avg("rain_rec"), 3).alias("p_rain_rec"),
    )
    .orderBy(F.desc("d3_rain"), F.desc("d1_rain"))
)
(by_flow.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.gold_reliability_by_flow"))
display(by_flow)

# COMMAND ----------

season = (
    F.when(F.month("tm_ef").isin(3, 4, 5), "1_봄")
    .when(F.month("tm_ef").isin(6, 7, 8), "2_여름")
    .when(F.month("tm_ef").isin(9, 10, 11), "3_가을")
    .otherwise("4_겨울")
)
by_season = (
    judge.withColumn("season", season)
    .groupBy("season", "lead_days")
    .agg(
        F.count("*").alias("n"),
        F.round(F.avg("rain_pos"), 3).alias("base_pos"),
        cond_avg("fcst_rain", "rain_pos").alias("hit_pos"),
        cond_avg("rain_pos", "fcst_rain").alias("pod_pos"),
    )
    .orderBy("season", F.desc("lead_days"))
)
(by_season.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.gold_reliability_by_season"))
display(by_season)

# COMMAND ----------

by_region = (
    judge.groupBy("reg_id", "name", "lead_days")
    .agg(
        F.count("*").alias("n"),
        F.sum("fcst_rain").alias("n_fcst_rain"),
        F.round(F.avg("rain_pos"), 3).alias("base_pos"),
        cond_avg("fcst_rain", "rain_pos").alias("hit_pos"),
        cond_avg("rain_pos", "fcst_rain").alias("pod_pos"),
    )
)
(by_region.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.forecast.gold_reliability_by_region"))

r1 = spark.table("workspace.forecast.gold_reliability_by_region").filter("lead_days = 1")
display(r1.orderBy(F.desc("hit_pos")).limit(10))
display(r1.orderBy("hit_pos").limit(10))

# COMMAND ----------

display(spark.table("workspace.forecast.gold_reliability_by_season"))

# COMMAND ----------

from pyspark.sql import functions as F

g = spark.table("workspace.forecast.gold_fcst_obs")

# 판단 회차 4개: 3·2·1일 전 17시 발표 + 당일 05시 발표
judge = g.filter(
    ((F.hour("tm_fc") == 17) & F.col("lead_days").between(1, 3)) |
    ((F.hour("tm_fc") == 5) & (F.col("lead_days") == 0))
)

# 계절 (예보 대상 시각의 월 기준)
m = F.month("tm_ef")
season = (F.when(m.isin(3, 4, 5), "1_봄")
           .when(m.isin(6, 7, 8), "2_여름")
           .when(m.isin(9, 10, 11), "3_가을")
           .otherwise("4_겨울"))

fr  = F.col("fcst_rain").cast("int")   # 비 예보 (1/0)
pos = F.col("rain_pos").cast("int")    # 0.1mm 이상 관측
rec = F.col("rain_rec").cast("int")    # 0.0 기록 포함 관측

cmp = (judge.withColumn("season", season)
       .groupBy("season", "lead_days")
       .agg(F.round(F.avg(pos), 3).alias("base_pos"),
            F.round(F.avg(rec), 3).alias("base_rec"),
            F.round(F.avg(F.when(fr == 1, pos)), 3).alias("hit_pos"),
            F.round(F.avg(F.when(fr == 1, rec)), 3).alias("hit_rec"))
       .withColumn("hit_gap", F.round(F.col("hit_rec") - F.col("hit_pos"), 3))
       .orderBy("season", F.desc("lead_days")))

display(cmp)

# COMMAND ----------

win = (judge.filter(F.month("tm_ef").isin(12, 1, 2))   # 겨울
            .filter(F.col("prep") > 0)                  # 비·눈 예보만
            .groupBy("prep")
            .agg(F.count("*").alias("n"),
                 F.round(F.avg(pos), 3).alias("hit_pos"),
                 F.round(F.avg(rec), 3).alias("hit_rec"))
            .withColumn("hit_gap", F.round(F.col("hit_rec") - F.col("hit_pos"), 3))
            .orderBy("prep"))

display(win)