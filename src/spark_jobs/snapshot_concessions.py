import os
from sedona.spark import SedonaContext


def main():
    builder = (
        SedonaContext.builder()
        .appName("snapshot-concessions")
        .master("local[2]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    spark = SedonaContext.create(builder.getOrCreate())

    url = (
        f"jdbc:postgresql://{os.environ['SUPABASE_DB_HOST']}:{os.environ['SUPABASE_DB_PORT']}"
        f"/{os.environ['SUPABASE_DB_NAME']}?sslmode=require"
    )

    query = """
    (
        SELECT
            concession_type || '-' || gid AS concession_id,
            concession_type,
            gid,
            gfwid,
            name,
            group_comp,
            area_ha,
            extensions.ST_AsText(geom) AS wkt
        FROM gfw.concession
    ) AS concessions_subq
    """

    df = (
        spark.read.format("jdbc")
        .option("url", url)
        .option("driver", "org.postgresql.Driver")
        .option("user", os.environ["SUPABASE_READER_USER"])
        .option("password", os.environ["SUPABASE_READER_PASSWORD"])
        .option("dbtable", query)
        .load()
    )

    total_rows = df.count()
    unique_ids = df.select("concession_id").distinct().count()
    print(f"Total baris: {total_rows} | Unique concession_id: {unique_ids}")
    assert total_rows == 2941 and unique_ids == 2941, (
        f"Expected 2941 rows & unique IDs, got total={total_rows}, unique={unique_ids}"
    )

    bucket = os.environ["S3_BUCKET"]
    output_path = f"s3a://{bucket}/ref/concessions"
    df.write.mode("overwrite").parquet(output_path)
    print(f"Berhasil simpan snapshot ke {output_path}")

    spark.stop()


if __name__ == "__main__":
    main()