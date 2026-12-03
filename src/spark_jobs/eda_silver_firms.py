import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = (
        SparkSession.builder
        .appName("GeoFire-Role3-EDA-Silver")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("S3_ENDPOINT", "http://localhost:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("S3_ACCESS_KEY"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("S3_SECRET_KEY"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    print("=== READ SILVER DATA FIRMS ===")
    bucket = os.environ.get("S3_BUCKET", "deforestasi-lake")

    # Path disesuaikan agar Spark langsung membaca file .parquet di dalam folder partisi
    base_path = f"s3a://{bucket}/silver/firms"
    file_pattern = f"s3a://{bucket}/silver/firms/*/*/*.parquet"
    try:
        df_silver = spark.read.option("basePath", base_path).parquet(file_pattern)
    except Exception:
        # Cadangan pencarian rekursif jika pola partisi berbeda
        df_silver = spark.read.option("recursiveFileLookup", "true").parquet(base_path)

    print("=== TREN TAHUNAN & BULANAN ===")
    trend_df = (
        df_silver
        .withColumn("year", F.year("acq_date"))
        .withColumn("month", F.month("acq_date"))
        .groupBy("year", "month")
        .agg(
            F.count("*").alias("total_hotspot"),
            F.sum("frp").alias("total_frp"),
            F.avg("frp").alias("avg_frp"),
        )
        .orderBy("year", "month")
    )
    trend_df.show(24, truncate=False)

    print("=== DISTRIBUSI TYPE & CONFIDENCE ===")
    dist_df = (
        df_silver
        .groupBy("type", "confidence")
        .agg(F.count("*").alias("jumlah"))
        .orderBy("jumlah", ascending=False)
    )
    dist_df.show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()