# Databricks notebook source
from pyspark.sql import functions as F

g = spark.table("workspace.forecast.gold_fcst_obs")
m = spark.table("workspace.forecast.silver_reg_stn_map").select("reg_id", "name")

# 판단 회차 4개 (신뢰도 표와 같은 기준)
judge = g.filter(
    ((F.hour("tm_fc") == 17) & F.col("lead_days").between(1, 3)) |
    ((F.hour("tm_fc") == 5) & (F.col("lead_days") == 0))
)

serve = (judge
         .groupBy("reg_id", "lead_days",
                  F.col("fcst_rain").cast("int").alias("fcst_rain"))
         .agg(F.count("*").alias("n"),
              F.round(F.avg(F.col("rain_pos").cast("int")), 3).alias("p_rain_pos"),
              F.round(F.avg(F.col("rain_rec").cast("int")), 3).alias("p_rain_rec"))
         .join(m, "reg_id")
         .select("reg_id", "name", "lead_days", "fcst_rain", "n", "p_rain_pos", "p_rain_rec")
         .orderBy("reg_id", F.desc("lead_days"), F.desc("fcst_rain")))

(serve.write.mode("overwrite")
      .option("overwriteSchema", "true")
      .saveAsTable("workspace.forecast.serving_reliability"))

t = spark.table("workspace.forecast.serving_reliability")
print("rows:", t.count())   # 기대: 91지역 × 리드 4 × 비 예보 여부 2 = 728
display(t.limit(16))

# COMMAND ----------

t = spark.table("workspace.forecast.serving_reliability")
print("rows:", t.count())   # 기대 728

# 비 예보 줄만 리드별로 합쳐서 전국 적중률 다시 계산
chk = (t.filter("fcst_rain = 1")
        .groupBy("lead_days")
        .agg(F.sum("n").alias("n_rain_fcst"),
             F.round(F.sum(F.col("n") * F.col("p_rain_pos")) / F.sum("n"), 3).alias("hit_pos"))
        .orderBy(F.desc("lead_days")))
display(chk)

# COMMAND ----------

import os

out_dir = "/Volumes/workspace/forecast/raw/serving"
os.makedirs(out_dir, exist_ok=True)

pdf = (spark.table("workspace.forecast.serving_reliability")
            .orderBy("reg_id", F.desc("lead_days"), F.desc("fcst_rain"))
            .toPandas())
pdf.to_csv(f"{out_dir}/serving_reliability.csv", index=False, encoding="utf-8")

print(len(pdf), "rows written")
print(os.listdir(out_dir))