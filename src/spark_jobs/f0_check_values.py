from vcommon import *

spark = get_spark("f0_check_values")
g = spark.read.parquet(s3("gold/hotspot_in_concession"))

for c in ["confidence", "daynight", "concession_type", "source", "type"]:
    print(f"=== {c} ===")
    g.groupBy(c).count().orderBy(c).show(20, truncate=False)    