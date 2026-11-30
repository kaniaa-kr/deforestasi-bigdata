import time
from datetime import date, datetime, timedelta

from airflow.decorators import dag, task

CHUNK_DAYS = 5  # batas aman API FIRMS (day_range=10 terbukti HTTP 400)
SP = "VIIRS_NOAA20_SP"
NRT = "VIIRS_NOAA20_NRT"

default_args = {
    "owner": "kania",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}


def _make_chunks(start_str: str, end_str: str, source: str, chunk_size: int = CHUNK_DAYS) -> list:
    cur, end = date.fromisoformat(start_str), date.fromisoformat(end_str)
    chunks = []
    while cur <= end:
        span = min(chunk_size, (end - cur).days + 1)
        chunks.append({"start_day": cur.isoformat(), "day_range": span, "source": source})
        cur += timedelta(days=span)
    return chunks


def _day_records(res, chunk: dict) -> list:
    """Samakan hasil fetch_and_silver_chunk menjadi satu catatan per hari."""
    if isinstance(res, list):          # versi firms.py lama: sudah daftar per hari
        return res
    start = date.fromisoformat(chunk["start_day"])
    days = [(start + timedelta(i)).isoformat() for i in range(chunk["day_range"])]
    if res.get("skipped"):
        return [{"day": d, "source": chunk["source"], "skipped": True, "silver_rows": 0} for d in days]
    return [{**r, "source": chunk["source"], "skipped": False} for r in res.get("days", [])]


@dag(
    dag_id="firms_backfill_2026",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # trigger manual
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "sp_start": "2026-01-01",
        "sp_end": "2026-08-31",
        "nrt_start": "2026-09-01",
        "nrt_end": "2026-11-27",
        "skip_existing": True,
    },
    tags=["firms", "backfill", "2026"],
)
def firms_backfill_2026():
    @task
    def plan_chunks(params=None) -> list:
        from ingestion import firms

        if date.fromisoformat(params["sp_end"]) >= date.fromisoformat(params["nrt_start"]):
            raise ValueError("Rentang SP dan NRT tumpang tindih: sp_end harus sebelum nrt_start")

        for day, src in [(params["sp_start"], SP), (params["sp_end"], SP),
                         (params["nrt_start"], NRT), (params["nrt_end"], NRT)]:
            firms.check_availability(day, source=src)

        sp_chunks = _make_chunks(params["sp_start"], params["sp_end"], SP)
        nrt_chunks = _make_chunks(params["nrt_start"], params["nrt_end"], NRT)
        all_chunks = sp_chunks + nrt_chunks
        print(f"Rencana: {len(sp_chunks)} chunk SP + {len(nrt_chunks)} chunk NRT = {len(all_chunks)} chunk")
        return all_chunks

    @task(max_active_tis_per_dag=2)  # maksimal 2 request paralel, aman dari HTTP 429
    def process_chunk(chunk: dict, params=None) -> list:
        from ingestion import firms

        res = firms.fetch_and_silver_chunk(
            start_day=chunk["start_day"],
            day_range=chunk["day_range"],
            source=chunk["source"],
            skip_existing=bool(params.get("skip_existing", True)),
        )
        records = _day_records(res, chunk)
        if not all(r.get("skipped") for r in records):
            time.sleep(1.5)  # jeda sopan hanya jika benar-benar memanggil API
        return records

    @task
    def summarize(nested_results: list):
        flat = [item for sub in nested_results for item in sub]
        skipped = sum(1 for r in flat if r.get("skipped"))
        done = [r for r in flat if not r.get("skipped")]
        total_rows = sum(r.get("silver_rows", 0) for r in done)
        zero_days = sorted(r["day"] for r in done if r.get("silver_rows", 0) == 0)
        print(f"SELESAI backfill: {len(flat)} hari ({len(done)} diproses, {skipped} di-skip), "
              f"{total_rows} baris silver baru.")
        if zero_days:
            print(f"PERHATIAN: {len(zero_days)} hari berisi 0 titik api (periksa): {zero_days[:10]}")

    summarize(process_chunk.expand(chunk=plan_chunks()))


firms_backfill_2026()
