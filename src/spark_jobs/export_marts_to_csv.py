import os
from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder.appName("GeoFire-Role3-Export-CSV")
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

    # 1. Ekspor Peringkat Konsesi ke CSV
    print("=== EXPORT CONCESSION RANKINGS KE CSV ===")
    rank_path = f"s3a://{bucket}/gold/marts/concession_rankings"
    df_rank = spark.read.parquet(rank_path)

    # Menyimpan sebagai 1 file CSV tunggal dengan header kolom
    output_rank_csv = f"s3a://{bucket}/gold/marts_csv/concession_rankings"
    df_rank.coalesce(1).write.mode("overwrite").option("header", "true").csv(
        output_rank_csv
    )
    print("✅ Berhasil ekspor concession_rankings ke CSV di MinIO!")

    # 2. Ekspor Hansen Lag Analysis ke CSV
    print("=== EXPORT HANSEN LAG ANALYSIS KE CSV ===")
    lag_path = f"s3a://{bucket}/gold/marts/hansen_lag_analysis"
    df_lag = spark.read.parquet(lag_path)

    output_lag_csv = f"s3a://{bucket}/gold/marts_csv/hansen_lag_analysis"
    df_lag.coalesce(1).write.mode("overwrite").option("header", "true").csv(
        output_lag_csv
    )
    print("✅ Berhasil ekspor hansen_lag_analysis ke CSV di MinIO!")

    spark.stop()


if __name__ == "__main__":
    main()