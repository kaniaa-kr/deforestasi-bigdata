from vcommon import *

spark = get_spark("d_validate")
gold = spark.read.parquet(s3("gold/hotspot_in_concession"))

# 1.000 hotspot_id acak
ids = [r[0] for r in gold.select("hotspot_id").distinct()
       .orderBy(F.rand(42)).limit(1000).collect()]
sub = gold.filter(F.col("hotspot_id").isin(ids))

pts = sub.select("hotspot_id", "longitude", "latitude").distinct().collect()
spark_pairs = {(str(r.hotspot_id), str(r.concession_id))
               for r in sub.select("hotspot_id", "concession_id").collect()}

# Query PostGIS (read-only) dengan VALUES
vals = ",".join(
    "('{}',{!r},{!r})".format(str(r.hotspot_id).replace("'", "''"),
                              float(r.longitude), float(r.latitude))
    for r in pts)

query = f"""
WITH pts(hid, lon, lat) AS (VALUES {vals})
SELECT p.hid AS hotspot_id,
       c.concession_type || '-' || c.gid::text AS concession_id
FROM pts p
JOIN gfw.concession c
  ON extensions.ST_Intersects(
       c.geom,
       extensions.ST_SetSRID(extensions.ST_MakePoint(p.lon, p.lat), 4326))
"""
pg_pairs = {(str(r.hotspot_id), str(r.concession_id))
            for r in read_pg(spark, query).collect()}

beda = spark_pairs ^ pg_pairs
bad_ids = {h for h, _ in beda}
n = len(pts)
print(f"TITIK DIUJI: {n}")
print(f"TITIK COCOK: {n - len(bad_ids)}  ({100 * (n - len(bad_ids)) / n:.2f}%)")
print("CONTOH BEDA:", list(beda)[:10])