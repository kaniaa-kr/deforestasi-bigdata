from vcommon import *
from pyspark.sql.window import Window

N_MAX = 100000
spark = get_spark("f2_bench_prepare")

pts = (read_silver(spark, "2018-01-01", "2026-12-31")
       .select("hotspot_id", "longitude", "latitude")
       .dropDuplicates(["hotspot_id"])
       .withColumn("rk", F.rand(42))
       .orderBy("rk").limit(N_MAX))

pts = (pts.withColumn("rn", F.row_number().over(Window.orderBy("rk")))
          .select("rn",
                  F.col("longitude").alias("lon"),
                  F.col("latitude").alias("lat"))
          .cache())

print("TITIK SAMPEL:", pts.count())
pts.coalesce(1).write.mode("overwrite") \
   .parquet("file:///opt/airflow/data/benchmark/points")
print("F2 PREPARE SELESAI")