from vcommon import *
from pyspark.sql.functions import year

spark = get_spark("v1_diagnose")

base = s3("silver/firms/")
s = spark.read.option("basePath", base).parquet(base)
print("=== SILVER: baris per tahun & source ===")
s.groupBy(year("dt").alias("tahun"), "source").count().orderBy("tahun", "source").show(50)
print("Nilai unik source:", [r[0] for r in s.select("source").distinct().collect()])

g = spark.read.parquet(s3("gold/hotspot_in_concession"))
print("=== GOLD: pasangan per tahun & source ===")
g.groupBy(year("dt").alias("tahun"), "source").count().orderBy("tahun", "source").show(50)