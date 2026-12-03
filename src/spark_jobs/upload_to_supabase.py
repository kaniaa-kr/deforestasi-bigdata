import os
from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder.appName("GeoFire-Role3-Upload-Supabase")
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

    # Kredensial Supabase PostgreSQL dari .env
    db_host = os.environ.get(
        "SUPABASE_DB_HOST", "aws-1-ap-northeast-1.pooler.supabase.com"
    )
    db_port = os.environ.get("SUPABASE_DB_PORT", "5432")
    db_name = os.environ.get("SUPABASE_DB_NAME", "postgres")
    db_user = os.environ.get(
        "SUPABASE_ETL_USER", "etl_writer.vamnvrybbnzmvbyoqvuk"
    )
    db_pass = os.environ.get("SUPABASE_ETL_PASSWORD", "badakjawa")

    jdbc_url = f"jdbc:postgresql://{db_host}:{db_port}/{db_name}?sslmode=require"
    properties = {
        "user": db_user,
        "password": db_pass,
        "driver": "org.postgresql.Driver",
    }

    # 1. Upload Concession Rankings ke Supabase
    print("=== READING CONCESSION RANKINGS FROM MINIO ===")
    rank_path = f"s3a://{bucket}/gold/marts/concession_rankings"
    df_rank = spark.read.parquet(rank_path)

    print("=== UPLOADING TO SUPABASE (TABLE: concession_rankings) ===")
    df_rank.write.jdbc(
        url=jdbc_url, table="concession_rankings", mode="overwrite", properties=properties
    )
    print("✅ Berhasil mengunggah concession_rankings ke Supabase!")

    # 2. Upload Hansen Lag Analysis ke Supabase
    print("=== READING HANSEN LAG ANALYSIS FROM MINIO ===")
    lag_path = f"s3a://{bucket}/gold/marts/hansen_lag_analysis"
    df_lag = spark.read.parquet(lag_path)

    print("=== UPLOADING TO SUPABASE (TABLE: hansen_lag_analysis) ===")
    df_lag.write.jdbc(
        url=jdbc_url, table="hansen_lag_analysis", mode="overwrite", properties=properties
    )
    print("✅ Berhasil mengunggah hansen_lag_analysis ke Supabase!")

    spark.stop()


if __name__ == "__main__":
    main()