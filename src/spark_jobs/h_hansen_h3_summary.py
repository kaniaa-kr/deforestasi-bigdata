from vcommon import *
from pyspark.sql.functions import col, expr

spark = get_spark("h_hansen_h3_summary")

YEARS = list(range(2018, 2026))
loss_cols = [f"loss_ha_{y}" for y in YEARS]

blocks = spark.read.parquet("file:///opt/airflow/data/hansen/blocks")
print("BLOK MASUK:", blocks.count())

# Indeks H3 r7 (format sama dengan gold/hotspot_in_concession)
df = blocks.withColumn("h3_r7", expr("ST_H3CellIDs(ST_Point(lon, lat), 7, false)[0]"))

# Digabung lintas tile, jadi sel di perbatasan tile tidak terpecah
summary = (df.groupBy("h3_r7")
           .agg(F.sum("forest_ha_2000").alias("forest_ha_2000"),
                *[F.sum(c).alias(c) for c in loss_cols])
           .withColumn("loss_ha_total", sum(col(c) for c in loss_cols)))

summary = summary.cache()
n = summary.count()

# Validasi: total luas sebelum dan sesudah agregasi harus sama
tin = blocks.agg(F.sum("forest_ha_2000")).first()[0]
tout = summary.agg(F.sum("forest_ha_2000")).first()[0]
print(f"SEL H3: {n:,}")
print(f"HUTAN 2000 (ha) masuk: {tin:,.2f} | keluar: {tout:,.2f}")
assert abs(tin - tout) / tin < 1e-9, "Total luas tidak sama!"

summary.orderBy("h3_r7").show(10, truncate=False)
(summary.agg(*[F.sum(c).alias(c) for c in loss_cols]).show(truncate=False))

summary.write.mode("overwrite").parquet(s3("gold/hansen_h3_summary"))

# Salinan 1 file Parquet untuk dibagikan ke Kayla/Naomy
summary.coalesce(1).write.mode("overwrite") \
    .parquet("file:///opt/airflow/data/export/hansen_h3_summary")
print("H SELESAI -> gold/hansen_h3_summary + data/export/hansen_h3_summary")