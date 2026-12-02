import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def main():
    spark = (
        SparkSession.builder.appName("GeoFire-Role3-Gold-Aggregation")
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
        )
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("S3_ACCESS_KEY"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("S3_SECRET_KEY"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    bucket = os.environ.get("S3_BUCKET", "deforestasi-lake")

    gold_concessions_path = f"s3a://{bucket}/gold/hotspot_in_concession"
    print("=== READ GOLD DATA FIRMS CONCESSIONS ===")
    try:
        df_gold = spark.read.parquet(gold_concessions_path)
    except Exception:
        df_gold = spark.read.option("recursiveFileLookup", "true").parquet(
            gold_concessions_path
        )

    # 1. Ekstrak tahun dari kolom 'dt'
    df_gold = df_gold.withColumn("year", F.year(F.to_date("dt")))

    # 2. Peringkat Konsesi & Jenis Industri
    print("=== PERINGKAT KONSESI TERTINGGI ===")
    concession_rank = (
        df_gold.groupBy("year", "concession_type", "concession_id")
        .agg(
            F.count("*").alias("total_hotspot"),
            F.sum("frp").alias("total_frp"),
            F.avg("frp").alias("avg_frp"),
        )
        .orderBy("year", F.col("total_hotspot").desc())
    )
    concession_rank.show(10, truncate=False)

    # 3. KORELASI SPASIO-TEMPORAL / LAG ANALYSIS (GRID H3_R7: t vs t+1)
    print("=== KORELASI SPASIO-TEMPORAL (LAG ANALYSIS GRID H3_R7) ===")
    grid_yearly = df_gold.groupBy("h3_r7", "year").agg(
        F.count("*").alias("hotspot_count_t"), F.sum("frp").alias("total_frp_t")
    )

    # Window function untuk melihat data di tahun berikutnya (t+1) pada grid H3 yang sama
    window_spec = Window.partitionBy("h3_r7").orderBy("year")
    lag_df = grid_yearly.withColumn(
        "hotspot_count_t1", F.lead("hotspot_count_t", 1).over(window_spec)
    ).withColumn("total_frp_t1", F.lead("total_frp_t", 1).over(window_spec))
    lag_df.show(15, truncate=False)

    # 4. Simpan Kedua Data Mart ke MinIO
    mart_rank_path = f"s3a://{bucket}/gold/marts/concession_rankings"
    mart_lag_path = f"s3a://{bucket}/gold/marts/hansen_lag_analysis"

    concession_rank.write.mode("overwrite").parquet(mart_rank_path)
    lag_df.write.mode("overwrite").parquet(mart_lag_path)
    print("=== BERHASIL MENYIMPAN DATA MART GOLD & LAG ANALYSIS ===")

    spark.stop()


if __name__ == "__main__":
    main()