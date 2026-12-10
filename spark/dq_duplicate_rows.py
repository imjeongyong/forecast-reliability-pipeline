import os
import sys
from dotenv import load_dotenv
from pyspark.sql import SparkSession, functions as F

load_dotenv()
os.environ["PYSPARK_PYTHON"] = sys.executable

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
n_dup = dup.count()
print("duplicate keys:", n_dup)
dup.show(5, truncate=False)

spark.stop()

if n_dup > 0:
    raise SystemExit(f"duplicate_rows FAIL: {n_dup} keys")
print("duplicate_rows PASS")
