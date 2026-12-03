# import os
# import h3
# from pyspark.sql import functions as F
# from pyspark.sql.types import StringType
# from sedona.spark import SedonaContext


# @F.udf(returnType=StringType())
# def to_h3_res7(lat, lon):
#     if lat is None or lon is None:
#         return None
#     return h3.latlng_to_cell(float(lat), float(lon), 7)


# def main():
#     builder = (
#         SedonaContext.builder()
#         .appName("spatial-join-concessions")
#         .master("local[2]")
#         .config("spark.driver.host", "127.0.0.1")
#         .config("spark.driver.memory", "4g")
#         .config("spark.sql.shuffle.partitions", "8")
#         .config("spark.python.worker.reuse", "false")
#         .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
#         .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
#         .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
#         .config("spark.hadoop.fs.s3a.path.style.access", "true")
#         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
#         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
#     )
#     spark = SedonaContext.create(builder.getOrCreate())

#     bucket = os.environ["S3_BUCKET"]
#     silver_base = f"s3a://{bucket}/silver/firms/"
#     concessions_path = f"s3a://{bucket}/ref/concessions"
#     gold_path = f"s3a://{bucket}/gold/hotspot_in_concession"

#     # 1. Baca silver/firms dengan basePath agar partisi source & dt terbaca
#     df_silver_raw = spark.read.option("basePath", silver_base).parquet(silver_base)

#     # Aturan SP > NRT mengikuti pola check_silver.py; jangan filter `type` di silver
#     sp_max = (
#         df_silver_raw.filter(F.col("source").endswith("_SP"))
#         .agg(F.max("dt"))
#         .first()[0]
#     )
#     df_silver = (
#         df_silver_raw.filter(
#             F.col("source").endswith("_SP") | (F.col("dt") > F.lit(sp_max))
#         )
#         .withColumn(
#             "point_geom",
#             F.expr("ST_Point(CAST(longitude AS DOUBLE), CAST(latitude AS DOUBLE))"),
#         )
#     )

#     # 2. Baca snapshot konsesi & konversi WKT ke geometri Sedona
#     df_concessions = (
#         spark.read.parquet(concessions_path)
#         .withColumn("poly_geom", F.expr("ST_GeomFromWKT(wkt)"))
#         .select(
#             "concession_id",
#             "concession_type",
#             "gid",
#             "gfwid",
#             "area_ha",
#             "poly_geom",
#         )
#     )

#     # 3. Broadcast spatial join hotspot x konsesi (ST_Intersects)
#     df_joined = df_silver.join(
#         F.broadcast(df_concessions),
#         F.expr("ST_Intersects(poly_geom, point_geom)"),
#         how="inner",
#     )

#     print("=== RENCANA EKSEKUSI SPARK (EXPLAIN) ===")
#     df_joined.explain()

#     # 4. Rekap distribusi kolom `type` pada data SP di dalam konsesi (Tugas C)
#     print("=== DISTRIBUSI TYPE PADA DATA SP DI DALAM KONSESI ===")
#     sp_in_conc = df_joined.filter(F.col("source").endswith("_SP"))
#     total_sp_in_conc = sp_in_conc.count()
#     if total_sp_in_conc > 0:
#         (
#             sp_in_conc.groupBy("type")
#             .agg(F.count("*").alias("jumlah_baris"))
#             .withColumn(
#                 "persen",
#                 F.round(F.col("jumlah_baris") * F.lit(100.0) / F.lit(total_sp_in_conc), 4),
#             )
#             .orderBy("type")
#             .show(truncate=False)
#         )
#     else:
#         print("Tidak ada baris berstatus *_SP yang jatuh di dalam konsesi.")

#     # 5. Tambah indeks H3 resolusi 7 & pertahankan pasangan unik (hotspot_id, concession_id)
#     # Catatan: kolom sensitif (name, group_comp) tidak ikut disertakan ke Gold
#     df_gold = (
#         df_joined.withColumn("h3_res7", to_h3_res7(F.col("latitude"), F.col("longitude")))
#         .drop("point_geom", "poly_geom")
#         .dropDuplicates(["hotspot_id", "concession_id"])
#     )

#     (
#         df_gold.coalesce(8)
#         .write.mode("overwrite")
#         .partitionBy("dt")
#         .parquet(gold_path)
#     )


#     unique_hotspots = df_gold.select("hotspot_id").distinct().count()
#     total_pairs = df_gold.count()
#     print(f"Selesai tulis ke {gold_path}")
#     print(f"Total pasangan (hotspot_id, concession_id): {total_pairs} | Unique hotspot_id: {unique_hotspots}")

#     spark.stop()


# if __name__ == "__main__":
#     main()


import argparse
from vcommon import *
from pyspark.sql.functions import broadcast, expr, col

ap = argparse.ArgumentParser()
ap.add_argument("--start", required=True)   # contoh 2026-08-15
ap.add_argument("--end", required=True)
args = ap.parse_args()

spark = get_spark("b_spatial_join")

# 1) Titik api (SP menggantikan NRT), jangan filter type di sini
hot = (read_silver(spark, args.start, args.end)
       .withColumn("geom", expr("ST_Point(CAST(longitude AS double), "
                                "CAST(latitude AS double))")))  # lon dulu, baru lat

# 2) Poligon konsesi (di-broadcast)
conc = (spark.read.parquet(s3("ref/concessions"))
        .withColumn("poly", expr("ST_GeomFromWKT(wkt)"))
        .select("concession_id", "concession_type", "area_ha", "poly"))

# 3) Join spasial
joined = hot.join(broadcast(conc), expr("ST_Intersects(poly, geom)"))

# 4) Cek rencana eksekusi: harus BroadcastIndexJoin / RangeJoin
plan = joined._jdf.queryExecution().executedPlan().toString()
print(plan)
if "CartesianProduct" in plan:
    raise SystemExit("GAGAL: join jadi CartesianProduct!")
print("JOIN OK ->",
      "BroadcastIndexJoin" if "BroadcastIndexJoin" in plan else "RangeJoin")

joined = joined.cache()

# 5) TUGAS C: tabel type di dalam konsesi (hanya SP), sebelum disaring
tbl = (joined.filter(col("source") == "SP")
       .groupBy("type").agg(F.countDistinct("hotspot_id").alias("n_titik")))
total = tbl.agg(F.sum("n_titik")).first()[0] or 0
tbl = tbl.withColumn("persen", F.round(col("n_titik") * 100.0 / F.lit(total), 2)) \
         .orderBy("type")
print("=== TABEL TYPE DALAM KONSESI (SP) ===")
tbl.show()
if total > 0:
    tbl.coalesce(1).write.mode("overwrite").option("header", True) \
       .csv(s3("ref/qc/type_in_concession"))
else:
    print("Tidak ada data SP pada rentang ini, tabel type TIDAK ditimpa.")

# 6) Saring non-vegetasi: buang SP dengan type != 0 (NRT tetap, type-nya kosong)
veg = joined.filter((col("source") == "NRT") | (col("type") == 0))

# 7) Indeks H3 resolusi 7, pasangan unik, simpan ke gold dipartisi dt
out = (veg
       .withColumn("h3_r7", expr("ST_H3CellIDs(geom, 7, false)[0]"))
       .select("hotspot_id", "concession_id", "concession_type", "area_ha",
               "latitude", "longitude", "acq_datetime_utc", "confidence",
               "frp", "daynight", "source", "type", "h3_r7", "dt")
       .dropDuplicates(["hotspot_id", "concession_id"]))

out.write.mode("overwrite").partitionBy("dt").parquet(s3("gold/hotspot_in_concession"))

g = spark.read.parquet(s3("gold/hotspot_in_concession"))
print("PASANGAN:", g.count(),
      "| TITIK UNIK:", g.select("hotspot_id").distinct().count())
print("B SELESAI")