import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def main():
    spark = (
        SparkSession.builder.appName("GeoFire-Role3-Export-Viz")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", "http://localhost:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("S3_ACCESS_KEY"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("S3_SECRET_KEY"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    bucket = os.environ.get("S3_BUCKET", "deforestasi-lake")
    out_dir = "/opt/airflow/outputs"

    df_rank = spark.read.parquet(f"s3a://{bucket}/gold/marts/concession_rankings")
    df_lag = spark.read.parquet(f"s3a://{bucket}/gold/marts/hansen_lag_analysis")
    df_joined = spark.read.parquet(f"s3a://{bucket}/gold/hotspot_in_concession")

    # 1. Data Tren Tahunan & Bulanan (2018-2026)
    print("=== EXPORT 1: TREN TAHUNAN & BULANAN ===")
    df_trend_yearly = (
        df_rank.groupBy("year")
        .agg(
            F.sum("total_hotspot").alias("total_hotspot"),
            F.round(F.sum("total_frp"), 2).alias("total_frp"),
            F.round(F.avg("avg_frp"), 2).alias("avg_frp"),
        )
        .orderBy("year")
    )
    df_trend_yearly.toPandas().to_csv(f"{out_dir}/viz1_trend_yearly.csv", index=False)

    # Cek kolom tanggal di hotspot_in_concession untuk tren bulanan
    cols = df_joined.columns
    date_col = "acq_date" if "acq_date" in cols else ("date" if "date" in cols else None)
    if date_col:
        df_trend_monthly = (
            df_joined.withColumn("year_month", F.date_format(F.col(date_col), "yyyy-MM"))
            .groupBy("year_month")
            .agg(
                F.count("*").alias("total_hotspot"),
                F.round(F.sum("frp"), 2).alias("total_frp"),
            )
            .orderBy("year_month")
        )
        df_trend_monthly.toPandas().to_csv(f"{out_dir}/viz1_trend_monthly.csv", index=False)

    # 2. Data Top 10 Konsesi & Perbandingan Jenis Izin
    print("=== EXPORT 2: TOP 10 KONSESI & SEKTOR ===")
    df_top10 = (
        df_rank.groupBy("concession_id", "concession_type", "area_ha")
        .agg(
            F.sum("total_hotspot").alias("total_hotspot"),
            F.round(F.sum("total_frp"), 2).alias("total_frp"),
            F.round(F.sum("total_hotspot") / (F.col("area_ha") / 1000.0), 2).alias("hotspot_per_1000ha"),
        )
        .orderBy(F.desc("total_hotspot"))
        .limit(10)
    )
    df_top10.toPandas().to_csv(f"{out_dir}/viz2_top10_concessions.csv", index=False)

    df_sector = (
        df_rank.groupBy("concession_type")
        .agg(
            F.countDistinct("concession_id").alias("jumlah_konsesi"),
            F.sum("total_hotspot").alias("total_hotspot"),
            F.round(F.sum("total_frp"), 2).alias("total_frp"),
            F.round(F.avg("hotspot_per_1000ha"), 2).alias("avg_hotspot_per_1000ha"),
        )
        .orderBy(F.desc("total_hotspot"))
    )
    df_sector.toPandas().to_csv(f"{out_dir}/viz2_sector_comparison.csv", index=False)

    # 3. Data Korelasi Lag (t vs t+1) — Filter 2018-2024 agar t dan t+1 lengkap
    print("=== EXPORT 3: KORELASI LAG HANSEN (t vs t+1) ===")
    df_lag_clean = (
        df_lag.filter((F.col("year") >= 2018) & (F.col("year") <= 2024))
        .filter(F.col("forest_loss_ha_t").isNotNull())
        .select(
            "h3_r7", "year", "hotspot_count_t", "total_frp_t",
            "hotspot_count_t1", "forest_ha_2000",
            "forest_loss_ha_t", "forest_loss_ha_t1"
        )
    )
    df_lag_clean.toPandas().to_csv(f"{out_dir}/viz3_lag_correlation.csv", index=False)

    # 4. Data Peta Hexbin H3 untuk Kepler.gl (Konversi h3_r7 Long -> Hex String 15 karakter)
    print("=== EXPORT 4: PETA HEXBIN H3 KEPLER.GL ===")
    df_kepler = (
        df_lag.groupBy("h3_r7")
        .agg(
            F.sum("hotspot_count_t").alias("total_hotspot_2018_2026"),
            F.round(F.sum("total_frp_t"), 2).alias("total_frp_2018_2026"),
            F.round(F.max("forest_ha_2000"), 2).alias("forest_ha_2000"),
            F.round(F.sum("forest_loss_ha_t"), 2).alias("total_forest_loss_ha"),
        )
        .withColumn("h3_index", F.lower(F.hex(F.col("h3_r7"))))
        .select("h3_index", "total_hotspot_2018_2026", "total_frp_2018_2026", "forest_ha_2000", "total_forest_loss_ha")
        .orderBy(F.desc("total_hotspot_2018_2026"))
    )
    df_kepler.toPandas().to_csv(f"{out_dir}/viz4_kepler_h3_map.csv", index=False)
    print("SELESAI! Semua CSV berhasil diekspor ke folder outputs/")
    spark.stop()

if __name__ == "__main__":
    main()