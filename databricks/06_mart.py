# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.forecast.dim_region AS
# MAGIC SELECT
# MAGIC   row_number() OVER (ORDER BY reg_id) AS region_key,
# MAGIC   reg_id,
# MAGIC   stn,
# MAGIC   name AS region_name,
# MAGIC   CASE
# MAGIC     WHEN reg_id LIKE '11A%'  THEN '서해5도'
# MAGIC     WHEN reg_id LIKE '11B%'  THEN '수도권'
# MAGIC     WHEN reg_id LIKE '11C1%' THEN '충북'
# MAGIC     WHEN reg_id LIKE '11C2%' THEN '충남'
# MAGIC     WHEN reg_id LIKE '11D1%' THEN '강원영서'
# MAGIC     WHEN reg_id LIKE '11D2%' THEN '강원영동'
# MAGIC     WHEN reg_id LIKE '11E%'  THEN '울릉도'
# MAGIC     WHEN reg_id LIKE '_1F1%' THEN '전북'
# MAGIC     WHEN reg_id LIKE '_1F2%' THEN '전남'
# MAGIC     WHEN reg_id LIKE '11G%'  THEN '제주'
# MAGIC     WHEN reg_id LIKE '11H1%' THEN '경북'
# MAGIC     WHEN reg_id LIKE '11H2%' THEN '경남'
# MAGIC   END AS area_name
# MAGIC FROM workspace.forecast.silver_reg_stn_map;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT area_name, count(*) AS cnt
# MAGIC FROM workspace.forecast.dim_region
# MAGIC GROUP BY area_name
# MAGIC ORDER BY cnt DESC, area_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.forecast.dim_date AS
# MAGIC SELECT
# MAGIC   CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC   d                                       AS full_date,
# MAGIC   year(d)                                 AS year,
# MAGIC   month(d)                                AS month,
# MAGIC   CASE
# MAGIC     WHEN month(d) IN (3, 4, 5)   THEN '봄'
# MAGIC     WHEN month(d) IN (6, 7, 8)   THEN '여름'
# MAGIC     WHEN month(d) IN (9, 10, 11) THEN '가을'
# MAGIC     ELSE '겨울'
# MAGIC   END                                     AS season,
# MAGIC   date_format(d, 'E')                     AS day_name,
# MAGIC   dayofweek(d) IN (1, 7)                  AS is_weekend
# MAGIC FROM (
# MAGIC   SELECT explode(sequence(DATE'2025-12-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS d
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   season,
# MAGIC   count(*)               AS days,
# MAGIC   count_if(is_weekend)   AS weekend_days
# MAGIC FROM workspace.forecast.dim_date
# MAGIC GROUP BY season
# MAGIC ORDER BY days DESC, season;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.forecast.dim_issue AS
# MAGIC SELECT
# MAGIC   row_number() OVER (ORDER BY lead_days DESC, issue_hour) AS issue_key,
# MAGIC   issue_hour,
# MAGIC   lead_days,
# MAGIC   concat(
# MAGIC     CASE WHEN lead_days = 0 THEN '당일' ELSE concat(lead_days, '일 전') END,
# MAGIC     ' ',
# MAGIC     lpad(CAST(issue_hour AS STRING), 2, '0'),
# MAGIC     '시'
# MAGIC   ) AS issue_label,
# MAGIC   (issue_hour = 17 AND lead_days BETWEEN 1 AND 3)
# MAGIC     OR (issue_hour = 5 AND lead_days = 0) AS is_decision_point
# MAGIC FROM (
# MAGIC   SELECT DISTINCT hour(tm_fc) AS issue_hour, lead_days
# MAGIC   FROM workspace.forecast.silver_fcst_land
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.forecast.dim_issue
# MAGIC ORDER BY issue_key;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.forecast.fact_forecast AS
# MAGIC SELECT
# MAGIC   r.region_key,
# MAGIC   di.date_key                AS issue_date_key,
# MAGIC   dt.date_key                AS target_date_key,
# MAGIC   i.issue_key,
# MAGIC   CASE WHEN hour(f.tm_ef) = 0 THEN '오전' ELSE '오후' END AS target_half,
# MAGIC   f.pop,
# MAGIC   f.prep,
# MAGIC   f.ta,
# MAGIC   CAST(f.prep > 0 AS INT)    AS is_rain_fcst
# MAGIC FROM workspace.forecast.silver_fcst_land f
# MAGIC JOIN workspace.forecast.dim_region r
# MAGIC   ON f.reg_id = r.reg_id
# MAGIC JOIN workspace.forecast.dim_date di
# MAGIC   ON CAST(f.tm_fc AS DATE) = di.full_date
# MAGIC JOIN workspace.forecast.dim_date dt
# MAGIC   ON CAST(f.tm_ef AS DATE) = dt.full_date
# MAGIC JOIN workspace.forecast.dim_issue i
# MAGIC   ON hour(f.tm_fc) = i.issue_hour
# MAGIC  AND f.lead_days = i.lead_days;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   count(*) AS total_rows,
# MAGIC   count(DISTINCT region_key, issue_date_key, issue_key, target_half) AS fcst_keys,
# MAGIC   sum(is_rain_fcst) AS rain_fcst_cnt
# MAGIC FROM workspace.forecast.fact_forecast;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.forecast.fact_observation AS
# MAGIC SELECT
# MAGIC   r.region_key,
# MAGIC   d.date_key   AS target_date_key,
# MAGIC   CASE WHEN hour(o.tm_ef) = 0 THEN '오전' ELSE '오후' END AS target_half,
# MAGIC   o.rain_pos   AS is_rain_pos,
# MAGIC   o.rain_rec   AS is_rain_rec,
# MAGIC   o.rn_sum
# MAGIC FROM workspace.forecast.silver_asos_halfday o
# MAGIC JOIN workspace.forecast.dim_region r
# MAGIC   ON o.stn = r.stn
# MAGIC JOIN workspace.forecast.dim_date d
# MAGIC   ON CAST(o.tm_ef AS DATE) = d.full_date
# MAGIC WHERE o.n_hours = 12;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   count(*) AS total_rows,
# MAGIC   count(DISTINCT region_key, target_date_key, target_half) AS obs_keys,
# MAGIC   round(avg(is_rain_pos), 3) AS rain_rate_pos,
# MAGIC   round(avg(is_rain_rec), 3) AS rain_rate_rec
# MAGIC FROM workspace.forecast.fact_observation;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   i.issue_label,
# MAGIC   count(*)            AS n,
# MAGIC   sum(f.is_rain_fcst) AS rain_fcst_cnt,
# MAGIC   round(sum(f.is_rain_fcst * o.is_rain_pos) / sum(f.is_rain_fcst), 3) AS hit_pos,
# MAGIC   round(sum(f.is_rain_fcst * o.is_rain_pos) / sum(o.is_rain_pos), 3)  AS pod_pos
# MAGIC FROM workspace.forecast.fact_forecast f
# MAGIC JOIN workspace.forecast.fact_observation o
# MAGIC   ON  f.region_key      = o.region_key
# MAGIC   AND f.target_date_key = o.target_date_key
# MAGIC   AND f.target_half     = o.target_half
# MAGIC JOIN workspace.forecast.dim_issue i
# MAGIC   ON f.issue_key = i.issue_key
# MAGIC WHERE i.is_decision_point
# MAGIC GROUP BY i.issue_key, i.issue_label
# MAGIC ORDER BY i.issue_key;