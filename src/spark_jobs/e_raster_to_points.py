import argparse, time
import numpy as np
import rasterio
import pyarrow as pa
import pyarrow.parquet as pq

ap = argparse.ArgumentParser()
ap.add_argument("--treecover", required=True)
ap.add_argument("--lossyear", required=True)
ap.add_argument("--out", required=True)
ap.add_argument("--min-cover", type=int, default=30)
args = ap.parse_args()

t0 = time.time()
total = 0
schema = pa.schema([("lon", pa.float64()), ("lat", pa.float64()),
                    ("lossyear", pa.int16())])

with rasterio.open(args.lossyear) as ly, rasterio.open(args.treecover) as tc, \
        pq.ParquetWriter(args.out, schema) as writer:
    T = ly.transform
    for _, win in ly.block_windows(1):        # baca per jendela, hemat RAM
        loss = ly.read(1, window=win)
        cover = tc.read(1, window=win)
        mask = (loss >= 18) & (loss <= 24) & (cover >= args.min_cover)
        if not mask.any():
            continue
        r, c = np.nonzero(mask)
        rows = r + win.row_off
        cols = c + win.col_off
        lon = T.c + (cols + 0.5) * T.a        # titik pusat piksel
        lat = T.f + (rows + 0.5) * T.e
        writer.write_table(pa.table(
            {"lon": lon, "lat": lat, "lossyear": loss[r, c].astype("int16")},
            schema=schema))
        total += len(lon)

print(f"BARIS: {total:,} | WAKTU: {time.time() - t0:.1f} detik")