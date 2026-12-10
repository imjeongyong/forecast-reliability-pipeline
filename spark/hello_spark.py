from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.master("local[*]").appName("hello").getOrCreate()

rows = [("108", 1.0), ("108", 0.0), ("90", 3.5)]
columns = ["stn_id", "rn"]
df = spark.createDataFrame(rows, columns)

df.printSchema()
df.groupBy("stn_id").agg(F.count("*").alias("n"), F.sum("rn").alias("rn_sum")).show()
spark.stop()
