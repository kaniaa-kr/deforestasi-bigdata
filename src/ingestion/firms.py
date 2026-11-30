"""Ingest NASA FIRMS (VIIRS) -> raw CSV + silver Parquet di data lake (MinIO).

Layout data lake:
  raw/firms/source=<SOURCE>/dt=<YYYY-MM-DD>/firms_<SOURCE>_<YYYY-MM-DD>.csv
  silver/firms/source=<SOURCE>/dt=<YYYY-MM-DD>/part-0000.parquet

Semua partisi silver memakai SATU skema (SILVER_SCHEMA), termasuk hari tanpa titik api,
agar Spark bisa membaca seluruh folder silver/firms/ sekaligus tanpa konflik tipe.
Kolom 'source' hanya ada sebagai kolom partisi (path); di dalam file namanya 'product'.
"""

import csv
import hashlib
import io
import os
import sys
from datetime import date, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from common import lake

BASE_URL = "https://firms.modaps.eosdis.nasa.gov/api"
SOURCE = os.environ.get("FIRMS_SOURCE", "VIIRS_NOAA20_NRT")
BBOX = os.environ.get("AOI_BBOX", "94.5,-6.5,119.5,6.5")  # west,south,east,north
MAX_DAY_RANGE = 5

REQUIRED_COLS = [
    "latitude",
    "longitude",
    "acq_date",
    "acq_time",
    "satellite",
    "confidence",
    "frp",
    "daynight",
]

# Skema tunggal untuk SEMUA partisi silver (harian, backfill, arsip)
SILVER_SCHEMA = pa.schema(
    [
        ("hotspot_id", pa.string()),
        ("latitude", pa.float64()),
        ("longitude", pa.float64()),
        ("acq_date", pa.string()),
        ("acq_time", pa.string()),
        ("acq_datetime_utc", pa.timestamp("us", tz="UTC")),
        ("satellite", pa.string()),
        ("instrument", pa.string()),
        ("confidence", pa.string()),
        ("frp", pa.float64()),
        ("daynight", pa.string()),
        ("bright_ti4", pa.float64()),
        ("bright_ti5", pa.float64()),
        ("scan", pa.float64()),
        ("track", pa.float64()),
        ("version", pa.string()),
        ("type", pa.int64()),
        ("product", pa.string()),
    ]
)
SILVER_COLS = [f.name for f in SILVER_SCHEMA]

# Kolom teks harus dibaca sebagai string (cegah 'version' atau 'acq_time' jadi angka)
CSV_STR_COLS = {
    c: str
    for c in [
        "acq_date",
        "acq_time",
        "confidence",
        "satellite",
        "instrument",
        "daynight",
        "version",
    ]
}
NUMERIC_COLS = [
    "latitude",
    "longitude",
    "frp",
    "bright_ti4",
    "bright_ti5",
    "scan",
    "track",
]


# ---------------------------------------------------------------- path di data lake
def raw_key(day: str, source: str = SOURCE) -> str:
    return f"raw/firms/source={source}/dt={day}/firms_{source}_{day}.csv"


def silver_key(day: str, source: str = SOURCE) -> str:
    return f"silver/firms/source={source}/dt={day}/part-0000.parquet"


# ---------------------------------------------------------------- HTTP
def _get(path: str, timeout=(10, 180)) -> str:
    """GET ke FIRMS. '{KEY}' pada path diganti MAP_KEY. Pesan error TIDAK memuat URL."""
    key = os.environ.get("FIRMS_MAP_KEY", "")
    if not key or key.startswith("ganti"):
        raise RuntimeError("FIRMS_MAP_KEY belum diisi di .env")
    try:
        r = requests.get(f"{BASE_URL}/{path.replace('{KEY}', key)}", timeout=timeout)
    except requests.RequestException as e:
        raise RuntimeError(f"Request FIRMS gagal ({type(e).__name__})") from None
    if r.status_code == 429:
        raise RuntimeError("FIRMS rate limit (HTTP 429), coba lagi nanti")
    if r.status_code != 200:
        raise RuntimeError(f"FIRMS HTTP {r.status_code}")
    return r.text


def check_availability(day: str, source: str = SOURCE) -> None:
    """Pastikan 'day' berada dalam rentang tersedia. Format tak dikenal -> peringatan saja."""
    text = _get(f"data_availability/csv/{{KEY}}/{source}")
    for r in csv.DictReader(io.StringIO(text)):
        if r.get("data_id") == source and r.get("max_date"):
            min_d, max_d = r.get("min_date", ""), r["max_date"]
            if min_d and day < min_d:
                raise RuntimeError(f"{source}: {day} sebelum min_date ({min_d})")
            if day > max_d:
                raise RuntimeError(f"{source}: {day} belum tersedia (max_date={max_d})")
            print(f"OK: {source} tersedia {min_d} s.d. {max_d}")
            return
    print("WARN: format data_availability tidak dikenali, lanjut tanpa pengecekan")


# ---------------------------------------------------------------- validasi
def validate_csv(text: str, day: str) -> int:
    """Validasi satu hari. Return jumlah baris. Raise bila skema/bbox/tanggal bermasalah."""
    reader = csv.DictReader(io.StringIO(text))
    cols = reader.fieldnames or []
    missing = [c for c in REQUIRED_COLS if c not in cols]
    if missing:
        raise RuntimeError(
            f"Respons FIRMS tidak valid. Kolom hilang: {missing}. Header: {cols[:6]}"
        )
    west, south, east, north = map(float, BBOX.split(","))
    total = bad = 0
    for r in reader:
        total += 1
        try:
            lat, lon = float(r["latitude"]), float(r["longitude"])
        except ValueError:
            bad += 1
            continue
        if not (south <= lat <= north and west <= lon <= east) or r["acq_date"] != day:
            bad += 1
    if total and bad / total > 0.01:
        raise RuntimeError(
            f"Validasi gagal ({day}): {bad}/{total} baris di luar bbox atau tanggal salah"
        )
    if total == 0:
        print(f"WARN: 0 baris untuk {day} (mungkin memang tidak ada titik api)")
    return total


# ---------------------------------------------------------------- ingest 1 hari (dipakai firms_daily)
def fetch_day(day: str, source: str = SOURCE) -> dict:
    text = _get(f"area/csv/{{KEY}}/{source}/{BBOX}/1/{day}").strip()
    rows = validate_csv(text, day)
    key = raw_key(day, source)
    lake.put_bytes(key, (text + "\n").encode())
    print(f"raw {day}: {rows} baris -> {key}")
    return {"day": day, "raw_key": key, "rows": rows}


# ---------------------------------------------------------------- normalisasi + Parquet
def normalize(df, source: str = SOURCE):
    """Normalisasi skema. Dipakai juga oleh loader arsip supaya silver identik.

    Input: DataFrame dari pd.read_csv(..., dtype=CSV_STR_COLS). Tidak boleh kosong.
    """
    import pandas as pd

    df = df.copy()
    for c in NUMERIC_COLS:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    df["acq_time"] = df["acq_time"].astype(str).str.zfill(4)
    df["acq_datetime_utc"] = pd.to_datetime(
        df["acq_date"].astype(str)
        + " "
        + df["acq_time"].str[:2]
        + ":"
        + df["acq_time"].str[2:],
        utc=True,
    )
    df["confidence"] = df["confidence"].str.lower()
    if "type" in df.columns:
        df["type"] = pd.to_numeric(df["type"], errors="coerce").astype("Int64")
    else:
        df["type"] = pd.array([pd.NA] * len(df), dtype="Int64")
    df["product"] = source
    # hotspot_id sengaja TIDAK memuat source, agar titik yang sama di SP dan NRT bisa dikenali
    df["hotspot_id"] = [
        hashlib.md5(f"{a:.5f}|{o:.5f}|{d}|{t}|{s}".encode()).hexdigest()[:16]
        for a, o, d, t, s in zip(
            df["latitude"],
            df["longitude"],
            df["acq_date"],
            df["acq_time"],
            df["satellite"],
        )
    ]
    df = df.drop_duplicates("hotspot_id")
    return df[[c for c in SILVER_COLS if c in df.columns]]


def to_parquet_bytes(df) -> bytes:
    """DataFrame (hasil normalize(), atau kosong) -> Parquet dengan SILVER_SCHEMA tetap."""
    out = df.copy()
    for name in SILVER_COLS:
        if name not in out.columns:
            out[name] = None
    for field in SILVER_SCHEMA:
        if pa.types.is_string(field.type):
            s = out[field.name]
            out[field.name] = s.astype(object).where(s.notna(), None)
    table = pa.Table.from_pandas(
        out[SILVER_COLS], schema=SILVER_SCHEMA, preserve_index=False, safe=False
    )
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def build_silver(day: str, source: str = SOURCE) -> dict:
    """raw CSV 1 hari -> silver Parquet. Hari kosong tetap menulis Parquet (skema sama)."""
    import pandas as pd

    raw = lake.get_bytes(raw_key(day, source))
    df = pd.read_csv(io.BytesIO(raw), dtype=CSV_STR_COLS)
    raw_rows = len(df)
    out = normalize(df, source) if raw_rows else df
    lake.put_bytes(silver_key(day, source), to_parquet_bytes(out))
    print(f"silver {day} [{source}]: {raw_rows} -> {len(out)} baris (setelah dedup)")
    return {"day": day, "raw_rows": raw_rows, "silver_rows": len(out)}


# ---------------------------------------------------------------- backfill multi-hari
def split_by_day(text: str):
    """CSV multi-hari -> (CSV header-saja, {acq_date: CSV hari itu})."""
    rows = list(csv.reader(io.StringIO(text.strip())))
    if not rows:
        return "", {}
    header, body = rows[0], rows[1:]
    if "acq_date" not in header:
        raise RuntimeError(f"Respons FIRMS tidak valid. Header: {header[:6]}")
    i = header.index("acq_date")
    by_day = {}
    for r in body:
        by_day.setdefault(r[i], []).append(r)

    def to_csv(rs):
        b = io.StringIO()
        w = csv.writer(b, lineterminator="\n")
        w.writerow(header)
        w.writerows(rs)
        return b.getvalue()

    return to_csv([]), {d: to_csv(rs) for d, rs in by_day.items()}


def process_chunk_text(
    text: str, start_day: str, day_range: int, source: str = SOURCE
) -> list:
    """Validasi tiap hari + cek kelengkapan, baru tulis raw per hari (semua atau tidak sama sekali)."""
    days = [
        (date.fromisoformat(start_day) + timedelta(i)).isoformat()
        for i in range(day_range)
    ]
    empty_csv, by_day = split_by_day(text)
    if not empty_csv:
        raise RuntimeError("Respons FIRMS kosong")
    stray = sorted(set(by_day) - set(days))
    if stray:
        raise RuntimeError(f"Tanggal di luar jendela chunk: {stray[:3]}")
    missing = [d for d in days if d not in by_day]
    total_rows = max(len(text.strip().splitlines()) - 1, 0)
    if missing:
        # API FIRMS biasanya hanya memotong respons di ekor tanggal saat volume baris sangat tinggi.
        # Jika total baris rendah atau tanggal kosong ada di tengah, itu memang 0 titik api.
        if day_range > 1 and days[-1] in missing and total_rows >= 50000:
            raise RuntimeError(
                f"Chunk tidak lengkap (kemungkinan day_range dipotong API). Hari kosong: {missing}"
            )
        print(
            f"WARN: {len(missing)} hari kosong (0 titik api) dalam chunk {start_day}: {missing}"
        )
    validated = []
    for d in days:  # validasi dulu semuanya sebelum menulis apa pun
        csv_d = by_day.get(d, empty_csv)
        validated.append((d, csv_d, validate_csv(csv_d, d)))
    out = []
    for d, csv_d, rows in validated:
        lake.put_bytes(raw_key(d, source), csv_d.encode())
        out.append({"day": d, "rows": rows})
    return out


def fetch_and_silver_chunk(
    start_day: str,
    day_range: int = 5,
    source: str = SOURCE,
    skip_existing: bool = True,
    end_day: str = None,
) -> dict:
    """Tarik day_range hari mulai start_day (1 request), pecah per acq_date, tulis raw + silver.

    end_day (opsional) memotong jendela agar tidak melewati data yang tersedia.
    skip_existing=True: lewati chunk jika SEMUA partisi silver-nya sudah ada.
    """
    if not 1 <= day_range <= MAX_DAY_RANGE:
        raise ValueError(f"day_range harus 1..{MAX_DAY_RANGE}")
    start = date.fromisoformat(start_day)
    if end_day:
        day_range = min(day_range, (date.fromisoformat(end_day) - start).days + 1)
        if day_range < 1:
            raise ValueError("end_day sebelum start_day")
    days = [(start + timedelta(i)).isoformat() for i in range(day_range)]
    if skip_existing and all(lake.exists(silver_key(d, source)) for d in days):
        print(f"SKIP {start_day}+{day_range} [{source}]: silver sudah ada")
        return {
            "start_day": start_day,
            "day_range": day_range,
            "source": source,
            "skipped": True,
            "days": [],
            "rows": 0,
        }
    text = _get(
        f"area/csv/{{KEY}}/{source}/{BBOX}/{day_range}/{start_day}", timeout=(10, 300)
    ).strip()
    process_chunk_text(text, start_day, day_range, source)
    results = [build_silver(d, source) for d in days]
    return {
        "start_day": start_day,
        "day_range": day_range,
        "source": source,
        "skipped": False,
        "days": results,
        "rows": sum(r["silver_rows"] for r in results),
    }


# ---------------------------------------------------------------- CLI
def _cli() -> None:
    cmd = sys.argv[1] if len(sys.argv) > 1 else "check"
    if cmd == "check":
        yday = (date.today() - timedelta(days=1)).isoformat()
        check_availability(yday)
        text = _get(f"area/csv/{{KEY}}/{SOURCE}/{BBOX}/1/{yday}")
        lines = text.strip().splitlines()
        print(f"Tes {yday}: {max(len(lines) - 1, 0)} baris")
        print("Kolom:", lines[0] if lines else "(kosong)")
    elif cmd == "run":  # run YYYY-MM-DD [SOURCE]
        day = sys.argv[2]
        src = sys.argv[3] if len(sys.argv) > 3 else SOURCE
        check_availability(day, src)
        print(fetch_day(day, src))
        print(build_silver(day, src))
    elif cmd == "chunk":  # chunk START N [SOURCE]
        src = sys.argv[4] if len(sys.argv) > 4 else SOURCE
        print(
            fetch_and_silver_chunk(
                sys.argv[2], int(sys.argv[3]), src, skip_existing=False
            )
        )
    elif cmd == "inspect":  # inspect YYYY-MM-DD [SOURCE]
        import pandas as pd

        src = sys.argv[3] if len(sys.argv) > 3 else SOURCE
        df = pd.read_parquet(io.BytesIO(lake.get_bytes(silver_key(sys.argv[2], src))))
        print("bentuk:", df.shape)
        print(df.dtypes)
        print("null per kolom:\n", df.isna().sum())
        print("hotspot_id unik:", df["hotspot_id"].is_unique)
        print("confidence:\n", df["confidence"].value_counts())
        print(df.head(3).T)
    else:
        print(
            "perintah: check | run DAY [SRC] | chunk START N [SRC] | inspect DAY [SRC]"
        )


if __name__ == "__main__":
    _cli()
