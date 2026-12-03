import os

from pyspark.sql import functions as F
from sedona.spark import SedonaContext

b = (
    SedonaContext.builder()
    .appName("check-silver")
    .master("local[2]")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
)
spark = SedonaContext.create(b.getOrCreate())

base = f"s3a://{os.environ['S3_BUCKET']}/silver/firms/"
df = spark.read.option("basePath", base).parquet(base)
df.printSchema()
print("baris:", df.count())

df.groupBy("source").agg(
    F.count("*").alias("baris"),
    F.min("dt").alias("dt_min"),
    F.max("dt").alias("dt_max"),
    F.countDistinct("dt").alias("hari"),
).show(truncate=False)

n_overlap = (
    df.groupBy("dt").agg(F.countDistinct("source").alias("n")).filter("n > 1").count()
)
print("tanggal dengan >1 source:", n_overlap)

# Aturan: untuk tanggal yang sudah ada di SP, abaikan NRT
sp_max = df.filter(F.col("source").endswith("_SP")).agg(F.max("dt")).first()[0]
clean = df.filter(F.col("source").endswith("_SP") | (F.col("dt") > F.lit(sp_max)))
print(
    "setelah aturan SP>NRT:",
    clean.count(),
    "| hotspot_id duplikat:",
    clean.groupBy("hotspot_id").count().filter("count > 1").count(),
)

df.groupBy("source").agg(
    F.sum(F.col("type").isNull().cast("int")).alias("type_null"),
    F.count("*").alias("baris"),
).show()
df.groupBy("source", "confidence").count().orderBy("source", "confidence").show()

(
    df.groupBy(F.date_format("dt", "yyyy-MM").alias("bulan"))
    .agg(F.count("*").alias("baris"), F.countDistinct("dt").alias("hari"))
    .withColumn("rata_per_hari", F.round(F.col("baris") / F.col("hari")))
    .orderBy("bulan")
    .show(20, truncate=False)
)

print("10 hari dengan titik api paling sedikit:")
df.groupBy("dt", "source").count().orderBy("count").show(10, truncate=False)

print("Sebaran type di SP:")
df.filter(F.col("source") == "VIIRS_NOAA20_SP").groupBy("type").count().orderBy(
    "type"
).show()

print("Harian 15 Okt - sekarang:")
df.filter(F.col("dt") >= "2026-10-15").groupBy("dt", "source").count().orderBy(
    "dt"
).show(50, truncate=False)

print("Per tahun:")
(
    df.groupBy(F.year("dt").alias("tahun"))
    .agg(F.count("*").alias("baris"), F.countDistinct("dt").alias("hari"))
    .orderBy("tahun")
    .show(20, truncate=False)
)

print("SKEMA & PEMBACAAN OK")
