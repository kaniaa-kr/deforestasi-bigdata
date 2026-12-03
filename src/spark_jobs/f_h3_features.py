import argparse, re
from vcommon import *
from pyspark.sql.functions import col, month, year
from pyspark.sql.window import Window

ap = argparse.ArgumentParser()
ap.add_argument("--dry-start", type=int, default=7)    # awal musim kering (bulan)
ap.add_argument("--dry-end", type=int, default=10)     # akhir musim kering (bulan)
args = ap.parse_args()

spark = get_spark("f_h3_features")
KEYS = ["h3_r7", "yr"]

g = (spark.read.parquet(s3("gold/hotspot_in_concession"))
     .withColumn("yr", year("dt"))
     .withColumn("mon", month("dt"))
     .cache())

# ---------- A. Fitur titik api (1 baris per hotspot_id) ----------
# Gold menyimpan pasangan (hotspot, konsesi). Titik yang jatuh di 2 konsesi
# muncul 2 kali, jadi dihapus duplikatnya sebelum dihitung.
pts = g.dropDuplicates(["hotspot_id"])

aggs = [
    F.count("*").alias("n_hotspot"),
    F.sum("frp").alias("total_frp"),
    F.sum(F.when(col("confidence") == "h", 1).otherwise(0)).alias("n_conf_high"),
    F.sum(F.when(col("daynight") == "D", 1).otherwise(0)).alias("n_siang"),
    F.sum(F.when(col("daynight") == "N", 1).otherwise(0)).alias("n_malam"),
    F.sum(F.when(col("mon").between(args.dry_start, args.dry_end), 1)
           .otherwise(0)).alias("n_musim_kering"),
    F.sum(F.when(col("source") == "NRT", 1).otherwise(0)).alias("n_nrt"),
]
aggs += [F.sum(F.when(col("mon") == m, 1).otherwise(0)).alias(f"n_bulan_{m:02d}")
         for m in range(1, 13)]

feat = (pts.groupBy(*KEYS).agg(*aggs)
        .withColumn("rasio_siang_malam",
                    F.when(col("n_malam") > 0, col("n_siang") / col("n_malam")))
        .withColumn("frac_siang", col("n_siang") / col("n_hotspot")))

# ---------- B. Fitur konsesi (pasangan unik H3 x tahun x konsesi) ----------
kons_u = g.select(*KEYS, "concession_id", "concession_type", "area_ha").distinct()
types = sorted(r[0] for r in kons_u.select("concession_type").distinct().collect())
slug = lambda t: re.sub(r"[^a-z0-9]+", "_", str(t).lower()).strip("_")

kons = kons_u.groupBy(*KEYS).agg(
    F.count("*").alias("n_konsesi"),
    F.avg("area_ha").alias("area_konsesi_rata2"),
    F.max("area_ha").alias("area_konsesi_max"),
    *[F.sum(F.when(col("concession_type") == t, 1).otherwise(0))
       .alias(f"n_konsesi_{slug(t)}") for t in types])

# Tipe dominan = tipe dengan pasangan titik-konsesi terbanyak (seri: urut abjad)
w = Window.partitionBy(*KEYS).orderBy(col("n").desc(), col("concession_type"))
tipe = (g.groupBy(*KEYS, "concession_type").agg(F.count("*").alias("n"))
        .withColumn("rk", F.row_number().over(w))
        .filter(col("rk") == 1)
        .select(*KEYS, col("concession_type").alias("tipe_konsesi_dominan")))

# ---------- C. Gabung ----------
out = (feat.join(kons, KEYS).join(tipe, KEYS)
       .withColumn("h3_r7_hex", F.lower(F.hex(col("h3_r7"))))   # untuk Kepler.gl
       .cache())

# ---------- D. Validasi ----------
n_rows = out.count()
n_uniq = out.select(*KEYS).distinct().count()
print(f"BARIS: {n_rows:,} | KUNCI (h3_r7, yr) UNIK: {n_uniq:,}")
assert n_rows == n_uniq, "Ada kunci ganda!"

tot_pts = g.select("hotspot_id").distinct().count()
tot_feat = out.agg(F.sum("n_hotspot")).first()[0]
print(f"TITIK UNIK di gold: {tot_pts:,} | jumlah n_hotspot: {tot_feat:,}")
assert tot_pts == tot_feat, "Total titik tidak cocok!"

frp_g = pts.agg(F.sum("frp")).first()[0]
frp_o = out.agg(F.sum("total_frp")).first()[0]
assert abs(frp_g - frp_o) <= 1e-6 * max(1.0, abs(frp_g)), "Total FRP tidak cocok!"

bulan = [f"n_bulan_{m:02d}" for m in range(1, 13)]
bad_bulan = out.filter(sum(col(c) for c in bulan) != col("n_hotspot")).count()
print("BARIS dengan jumlah bulan != n_hotspot (harus 0):", bad_bulan)
assert bad_bulan == 0

bad_hex = out.filter(~col("h3_r7_hex").startswith("87")).count()
print("h3_r7_hex yang tidak berawalan '87' (harus 0):", bad_hex)

out.groupBy("yr").agg(F.count("*").alias("n_sel"),
                      F.sum("n_hotspot").alias("n_hotspot")).orderBy("yr").show()
(out.orderBy(col("n_hotspot").desc())
    .select("h3_r7_hex", "yr", "n_hotspot", "total_frp", "n_conf_high",
            "rasio_siang_malam", "n_musim_kering", "n_konsesi", "tipe_konsesi_dominan")
    .show(10, truncate=False))

# ---------- E. Simpan ----------
out.write.mode("overwrite").parquet(s3("gold/features_h3_year"))
out.coalesce(1).write.mode("overwrite") \
   .parquet("file:///opt/airflow/data/export/features_h3_year")
print("F SELESAI -> gold/features_h3_year + data/export/features_h3_year")