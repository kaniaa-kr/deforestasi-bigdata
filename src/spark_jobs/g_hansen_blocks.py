import argparse, glob, os, re, time
import numpy as np
import rasterio
from rasterio.windows import Window
import pyarrow as pa
import pyarrow.parquet as pq

R = 6371008.8                 # jari-jari bumi (m)
PIX = 0.00025                 # ukuran piksel Hansen (derajat)
YEARS = list(range(18, 26))   # lossyear 18..25 = 2018..2025

ap = argparse.ArgumentParser()
ap.add_argument("--indir", default="data/hansen")
ap.add_argument("--outdir", default="data/hansen/blocks")
ap.add_argument("--block", type=int, default=10)       # blok b x b piksel
ap.add_argument("--rows", type=int, default=1000)      # tinggi jendela baca
ap.add_argument("--min-cover", type=int, default=30)
ap.add_argument("--tile", default=None)                # contoh: 00N_100E
args = ap.parse_args()

b = args.block
assert args.rows % b == 0, "--rows harus kelipatan --block"
os.makedirs(args.outdir, exist_ok=True)

schema = pa.schema(
    [("lon", pa.float64()), ("lat", pa.float64()), ("forest_ha_2000", pa.float64())]
    + [(f"loss_ha_{2000 + y}", pa.float64()) for y in YEARS])


def pixel_area_ha(lat_c):
    """Luas 1 piksel (ha) di lintang lat_c (derajat). Mengecil ke arah kutub."""
    lat = np.radians(lat_c)
    half = np.radians(PIX) / 2
    m2 = R**2 * np.radians(PIX) * (np.sin(lat + half) - np.sin(lat - half))
    return m2 / 10000.0


lossfiles = sorted(glob.glob(os.path.join(args.indir, "**", "*lossyear*.tif"),
                             recursive=True))
tiles = []
for lf in lossfiles:
    m = re.search(r"lossyear_(\d{2}[NS]_\d{3}[EW])", os.path.basename(lf))
    if not m:
        continue
    tid = m.group(1)
    tf = lf.replace("lossyear", "treecover2000")
    if not os.path.exists(tf):
        print(f"LEWAT {tid}: file treecover2000 tidak ada")
        continue
    if args.tile and tid != args.tile:
        continue
    tiles.append((tid, lf, tf))

print(f"TILE DIPROSES: {len(tiles)}")
grand_t0 = time.time()

for tid, lf, tf in tiles:
    t0 = time.time()
    out = os.path.join(args.outdir, f"hansen_blocks_{tid}.parquet")
    n_rows, forest_total, loss_total = 0, 0.0, 0.0

    with rasterio.open(lf) as ly, rasterio.open(tf) as tc, \
            pq.ParquetWriter(out, schema) as writer:
        H, W = ly.height, ly.width
        assert H % b == 0 and W % b == 0, f"ukuran {H}x{W} tidak habis dibagi {b}"
        T = ly.transform
        nbc = W // b
        lon_c = T.c + (np.arange(nbc) + 0.5) * b * T.a

        for r0 in range(0, H, args.rows):
            h = min(args.rows, H - r0)
            win = Window(0, r0, W, h)
            loss = ly.read(1, window=win)
            cover = tc.read(1, window=win)
            forest = cover >= args.min_cover
            nbr = h // b

            f_cnt = forest.reshape(nbr, b, nbc, b).sum(axis=(1, 3), dtype=np.int32)
            keep = f_cnt > 0
            if not keep.any():
                continue

            lat_c = T.f + (r0 + (np.arange(nbr) + 0.5) * b) * T.e
            area = pixel_area_ha(lat_c)                       # ha per piksel, per baris blok
            rr, cc = np.nonzero(keep)

            cols = {
                "lon": lon_c[cc],
                "lat": lat_c[rr],
                "forest_ha_2000": f_cnt[rr, cc] * area[rr],
            }
            for y in YEARS:
                cnt = ((loss == y) & forest).reshape(nbr, b, nbc, b) \
                          .sum(axis=(1, 3), dtype=np.int32)
                cols[f"loss_ha_{2000 + y}"] = cnt[rr, cc] * area[rr]

            writer.write_table(pa.table(cols, schema=schema))
            n_rows += len(rr)
            forest_total += float(cols["forest_ha_2000"].sum())
            loss_total += sum(float(cols[f"loss_ha_{2000 + y}"].sum()) for y in YEARS)

    print(f"{tid}: {n_rows:,} blok | hutan2000 {forest_total:,.0f} ha | "
          f"loss18-25 {loss_total:,.0f} ha | {time.time() - t0:.0f} dtk")

print(f"SELESAI. Total waktu {(time.time() - grand_t0) / 60:.1f} menit")