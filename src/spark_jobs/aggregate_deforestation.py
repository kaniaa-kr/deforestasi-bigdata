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
    spark.sparkContext.setLogLevel("WARN")

    bucket = os.environ.get("S3_BUCKET", "deforestasi-lake")

    gold_concessions_path = f"s3a://{bucket}/gold/hotspot_in_concession"
    gold_hansen_path = f"s3a://{bucket}/gold/hansen_h3_summary"

    print("=== 1. READ GOLD DATA: FIRMS IN CONCESSIONS & HANSEN H3 SUMMARY ===")
    df_gold = (
        spark.read.option("basePath", f"{gold_concessions_path}/")
        .parquet(f"{gold_concessions_path}/")
        .withColumn("year", F.year(F.to_date("dt")))
    )
    df_hansen = spark.read.parquet(gold_hansen_path)

    # 2. Peringkat Konsesi & Jenis Industri (concession_rankings)
    print("=== 2. AGREGASI PERINGKAT KONSESI TERTINGGI ===")
    concession_rank = (
        df_gold.groupBy("year", "concession_type", "concession_id")
        .agg(
            F.first("area_ha").alias("area_ha"),
            F.count("*").alias("total_hotspot"),
            F.sum("frp").alias("total_frp"),
            F.avg("frp").alias("avg_frp"),
        )
        .withColumn(
            "hotspot_per_1000ha",
            F.when(
                F.col("area_ha") > 0,
                F.round(F.col("total_hotspot") * F.lit(1000.0) / F.col("area_ha"), 4),
            ).otherwise(F.lit(0.0)),
        )
        .orderBy("year", F.col("total_hotspot").desc())
    )
    concession_rank.show(10, truncate=False)

    # 3. Unpivot Data Hansen (loss_ha_2018 .. loss_ha_2025) ke format (h3_r7, year, forest_loss_ha_t)
    print("=== 3. UNPIVOT & JOIN HANSEN TREE COVER LOSS (LAG ANALYSIS t vs t+1) ===")
    hansen_yearly = df_hansen.select(
        "h3_r7",
        "forest_ha_2000",
        F.expr(
            """stack(8,
                2018, loss_ha_2018,
                2019, loss_ha_2019,
                2020, loss_ha_2020,
                2021, loss_ha_2021,
                2022, loss_ha_2022,
                2023, loss_ha_2023,
                2024, loss_ha_2024,
                2025, loss_ha_2025
            ) as (year, forest_loss_ha_t)"""
        ),
    )

    w_hansen = Window.partitionBy("h3_r7").orderBy("year")
    hansen_lag = hansen_yearly.withColumn(
        "forest_loss_ha_t1", F.lead("forest_loss_ha_t", 1).over(w_hansen)
    )

    grid_yearly = df_gold.groupBy("h3_r7", "year").agg(
        F.count("*").alias("hotspot_count_t"),
        F.sum("frp").alias("total_frp_t"),
    )

    w_hotspot = Window.partitionBy("h3_r7").orderBy("year")
    hotspot_lag = grid_yearly.withColumn(
        "hotspot_count_t1", F.lead("hotspot_count_t", 1).over(w_hotspot)
    ).withColumn(
        "total_frp_t1", F.lead("total_frp_t", 1).over(w_hotspot)
    )

    lag_df = (
        hotspot_lag.join(hansen_lag, on=["h3_r7", "year"], how="left")
        .select(
            "h3_r7",
            "year",
            "hotspot_count_t",
            "total_frp_t",
            "hotspot_count_t1",
            "total_frp_t1",
            "forest_ha_2000",
            "forest_loss_ha_t",
            "forest_loss_ha_t1",
        )
        .orderBy(F.col("hotspot_count_t").desc())
    )
    lag_df.show(15, truncate=False)

    # 4. Simpan Kedua Data Mart ke MinIO
    mart_rank_path = f"s3a://{bucket}/gold/marts/concession_rankings"
    mart_lag_path = f"s3a://{bucket}/gold/marts/hansen_lag_analysis"

    concession_rank.write.mode("overwrite").parquet(mart_rank_path)
    lag_df.write.mode("overwrite").parquet(mart_lag_path)

    print(f"Total baris concession_rankings : {concession_rank.count():,}")
    print(f"Total baris hansen_lag_analysis : {lag_df.count():,}")
    print("=== BERHASIL MENYIMPAN DATA MART GOLD & LAG ANALYSIS KE MINIO ===")

    spark.stop()


if __name__ == "__main__":
    main()