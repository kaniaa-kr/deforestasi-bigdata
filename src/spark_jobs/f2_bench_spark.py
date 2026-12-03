import json, statistics, time
from vcommon import *
from pyspark.sql.functions import broadcast, expr

SCALES = [1000, 10000, 100000]
REPS = 3

spark = get_spark("f2_bench_spark")

pts_all = (spark.read.parquet("file:///opt/airflow/data/benchmark/points")
           .select("rn", "lon", "lat").cache())
pts_all.count()   # baca file sekali di luar pengukuran waktu

conc = (spark.read.parquet(s3("ref/concessions"))
        .withColumn("poly", expr("ST_GeomFromWKT(wkt)"))
        .select("concession_id", "poly"))


def build(n):
    p = (pts_all.filter(F.col("rn") <= n)
         .withColumn("geom", expr("ST_Point(lon, lat)")))
    return p.join(broadcast(conc), expr("ST_Intersects(poly, geom)"))


def run(n):
    j = build(n)
    t0 = time.time()
    c = j.count()
    return time.time() - t0, c


# Cek jenis join sekali
plan = build(1000)._jdf.queryExecution().executedPlan().toString()
print("JOIN:", "BroadcastIndexJoin" if "BroadcastIndexJoin" in plan else "BUKAN broadcast index!")

run(1000)   # pemanasan (JIT, koneksi S3), tidak dicatat

results = []
for n in SCALES:
    times, cnt = [], None
    for _ in range(REPS):
        t, cnt = run(n)
        times.append(t)
    row = {"n": n, "spark_median_s": round(statistics.median(times), 3),
           "spark_all_s": [round(t, 3) for t in times], "pairs_spark": cnt}
    results.append(row)
    print(row)

with open("/opt/airflow/data/benchmark/spark_results.json", "w") as f:
    json.dump(results, f, indent=2)
print("F2 SPARK SELESAI")