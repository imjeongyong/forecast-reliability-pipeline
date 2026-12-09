import os
from pyspark.sql import SparkSession, functions as F

jar = os.path.expanduser(r"~\.ivy2.5.2\jars\org.postgresql_postgresql-42.7.15.jar")

spark = (
    SparkSession.builder.master("local[*]").appName("dq_duplicate_rows")
    .config("spark.driver.extraClassPath", jar)
    .getOrCreate()
)

df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://localhost:5433/dw")
    .option("dbtable", "raw.vilage_fcst")
    .option("user", os.environ["DW_USER"])
    .option("password", os.environ["DW_PASSWORD"])
    .load()
)
print("total rows:", df.count())

key = ["base_date", "base_time", "nx", "ny", "category", "fcst_date", "fcst_time"]
dup = df.groupBy(key).count().filter(F.col("count") > 1)
print("duplicate keys:", dup.count())
dup.show(5, truncate=False)

spark.stop()
