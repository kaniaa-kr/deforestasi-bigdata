#HANYA UTK MASTIIN DATA GA ADA YANG ANEH

from vcommon import *
from pyspark.sql.functions import col

spark = get_spark("i_check_hansen")
g = spark.read.parquet(s3("gold/hansen_h3_summary"))

print("SEL H3:", g.count(), "| h3_r7 unik:", g.select("h3_r7").distinct().count())
g.agg(F.max("forest_ha_2000").alias("max_forest"),
      F.avg("forest_ha_2000").alias("rata2_forest")).show()
print("SEL DENGAN LOSS > FOREST (harus 0):",
      g.filter(col("loss_ha_total") > col("forest_ha_2000") + 1e-6).count())
print("SEL DENGAN FOREST > 700 ha:",
      g.filter(col("forest_ha_2000") > 700).count())