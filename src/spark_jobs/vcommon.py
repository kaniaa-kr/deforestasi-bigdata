import os
from pyspark.sql import SparkSession, functions as F
from sedona.spark import SedonaContext

BUCKET = os.environ.get("S3_BUCKET", "deforestasi-lake")


def s3(path: str) -> str:
    return f"s3a://{BUCKET}/{path}"


def get_spark(app: str):
    spark = (
        SparkSession.builder.appName(app)
        .master("local[4]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.registrator",
                "org.apache.sedona.core.serde.SedonaKryoRegistrator")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    return SedonaContext.create(spark)


def read_pg(spark, query: str):
    """Baca hasil query dari Supabase lewat JDBC (user read-only)."""
    url = (f"jdbc:postgresql://{os.environ['SUPABASE_DB_HOST']}:"
           f"{os.environ.get('SUPABASE_DB_PORT', '5432')}/"
           f"{os.environ.get('SUPABASE_DB_NAME', 'postgres')}?sslmode=require")
    return (
        spark.read.format("jdbc")
        .option("url", url)
        .option("dbtable", f"({query}) t")
        .option("user", os.environ["SUPABASE_READER_USER"])
        .option("password", os.environ["SUPABASE_READER_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .load()
    )


def read_silver(spark, start: str, end: str):
    """Baca silver FIRMS. Untuk tanggal yang sudah ada di SP, NRT diabaikan.
    Kolom source dinormalisasi: VIIRS_NOAA20_SP -> SP, VIIRS_NOAA20_NRT -> NRT."""
    base = s3("silver/firms/")
    df = (spark.read.option("basePath", base).parquet(base)
          .filter(F.col("dt").between(F.lit(start).cast("date"),
                                      F.lit(end).cast("date")))
          .withColumn("source",
                      F.when(F.col("source").endswith("_SP"), F.lit("SP"))
                       .when(F.col("source").endswith("_NRT"), F.lit("NRT"))
                       .otherwise(F.col("source"))))
    sp = df.filter(F.col("source") == "SP")
    sp_dates = sp.select("dt").distinct()
    nrt = df.filter(F.col("source") == "NRT").join(sp_dates, "dt", "left_anti")
    return sp.unionByName(nrt)