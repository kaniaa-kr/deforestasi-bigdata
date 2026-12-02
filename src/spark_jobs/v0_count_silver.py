from vcommon import *

spark = get_spark("v0_count")
base = s3("silver/firms/")
df = spark.read.option("basePath", base).parquet(base)
print("TOTAL BARIS:", df.count())   # target 1.344.329
df.groupBy("source").count().show()
df.printSchema()