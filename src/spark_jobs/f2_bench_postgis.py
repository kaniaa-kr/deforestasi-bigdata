import json, os, statistics, time
import psycopg2
import pyarrow.parquet as pq

SCALES = [1000, 10000, 100000]
REPS = 3


def load_env(path=".env"):
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


load_env()

t = pq.read_table("data/benchmark/points")
rows = sorted(zip(t["rn"].to_pylist(), t["lon"].to_pylist(), t["lat"].to_pylist()))
print("TITIK DIBACA:", len(rows))

conn = psycopg2.connect(
    host=os.environ["SUPABASE_DB_HOST"],
    port=os.environ.get("SUPABASE_DB_PORT", "5432"),
    dbname=os.environ.get("SUPABASE_DB_NAME", "postgres"),
    user=os.environ["SUPABASE_READER_USER"],
    password=os.environ["SUPABASE_READER_PASSWORD"],
    sslmode="require",
)
conn.autocommit = True
cur = conn.cursor()
cur.execute("SET statement_timeout = '300s'")

Q = """
SELECT count(*)
FROM unnest(%s::int[], %s::float8[], %s::float8[]) AS p(rn, lon, lat)
JOIN gfw.concession c
  ON extensions.ST_Intersects(
       c.geom,
       extensions.ST_SetSRID(extensions.ST_MakePoint(p.lon, p.lat), 4326))
"""


def args_for(n):
    sub = rows[:n]
    return ([r[0] for r in sub], [r[1] for r in sub], [r[2] for r in sub])


def run(n):
    a = args_for(n)
    t0 = time.time()
    cur.execute(Q, a)
    c = cur.fetchone()[0]
    return time.time() - t0, c


run(1000)   # pemanasan

results = []
for n in SCALES:
    walls, cnt = [], None
    for _ in range(REPS):
        w, cnt = run(n)
        walls.append(w)
    cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + Q, args_for(n))
    server_ms = cur.fetchone()[0][0]["Execution Time"]
    row = {"n": n, "pg_wall_median_s": round(statistics.median(walls), 3),
           "pg_server_ms": round(server_ms, 1), "pairs_pg": cnt}
    results.append(row)
    print(row)

os.makedirs("data/benchmark", exist_ok=True)
with open("data/benchmark/postgis_results.json", "w") as f:
    json.dump(results, f, indent=2)

# ---- Gabung dengan hasil Spark ----
sp_path = "data/benchmark/spark_results.json"
if os.path.exists(sp_path):
    sp = {r["n"]: r for r in json.load(open(sp_path))}
    lines = ["| Titik | Spark+Sedona (s) | PostGIS total (s) | PostGIS server (ms) "
             "| Pasangan Spark | Pasangan PostGIS | Cocok |",
             "|---|---|---|---|---|---|---|"]
    for r in results:
        s = sp.get(r["n"], {})
        ok = "ya" if s.get("pairs_spark") == r["pairs_pg"] else "BEDA"
        lines.append(f"| {r['n']:,} | {s.get('spark_median_s')} | {r['pg_wall_median_s']} "
                     f"| {r['pg_server_ms']} | {s.get('pairs_spark')} | {r['pairs_pg']} | {ok} |")
    md = "\n".join(lines)
    print("\n" + md)
    open("data/benchmark/benchmark_hasil.md", "w", encoding="utf-8").write(md)
else:
    print("spark_results.json belum ada, jalankan f2_bench_spark.py dulu.")