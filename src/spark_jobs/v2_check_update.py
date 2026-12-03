from vcommon import *

spark = get_spark("v2_check_update")
base = s3("silver/firms/")
df = spark.read.option("basePath", base).parquet(base)

print("TOTAL BARIS SILVER:", df.count())
(df.filter(F.col("dt") >= F.lit("2026-11-27").cast("date"))
   .groupBy("source", "dt").count()
   .orderBy("dt").show(20, truncate=False))