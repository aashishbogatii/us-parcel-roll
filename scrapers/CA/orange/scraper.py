"""OC assessor query.php -> raw.db."""

import json
import sqlite3
import threading
import time
import zlib
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone

import duckdb
from curl_cffi import requests

RETRY_CODES = {429, 503}
MAX_RETRIES = 3
MAX_BLOCKED_IN_A_ROW = 10


def run(county, limit=None):
    apns = parcel_list(county)
    db = sqlite3.connect(county.raw_dir / "raw.db")
    db.executescript("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")
    db.execute("CREATE TABLE IF NOT EXISTS raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    done = {r[0] for r in db.execute("SELECT apn FROM raw WHERE status != 'error'")}
    todo = [a for a in apns if a not in done][:limit]
    threads = county.get("scrape.concurrency", 20)
    delay = county.get("scrape.delay", 0)    # seconds per request
    url = county.get("roll_url")
    print(f"  {len(apns):,} parcels, {len(todo):,} to fetch ({threads} threads)")

    local = threading.local()
    stop = threading.Event()
    pause = {"until": 0.0}
    lock = threading.Lock()

    def fetch(apn):
        """Fetch one APN; 429/503 pauses all threads."""
        if stop.is_set():
            return apn, "skipped", None
        if not hasattr(local, "s"):
            local.s = requests.Session(impersonate="chrome")
        try:
            for attempt in range(MAX_RETRIES + 1):
                stop.wait(max(0.0, pause["until"] - time.monotonic()))
                r = local.s.get(url, params={"apn": apn}, timeout=45)
                stop.wait(delay)
                if r.status_code not in RETRY_CODES:
                    break
                if attempt == MAX_RETRIES:
                    return apn, "blocked", None
                try:
                    seconds = float(r.headers.get("Retry-After"))
                except (TypeError, ValueError):
                    seconds = 5.0
                seconds *= 2 ** attempt
                with lock:
                    pause["until"] = max(pause["until"], time.monotonic() + seconds)
                print(f"  {r.status_code}: all threads pause {seconds:.0f}s (retry {attempt + 1}/{MAX_RETRIES})")
            body = r.json()
            if not body.get("error"):
                return apn, "ok", body
            if "No data found" in (body.get("errorMessage") or ""):
                return apn, "no_data", body
            return apn, "error", body
        except Exception as e:
            return apn, "error", {"error": str(e)}

    queue = iter(todo)
    running = set()
    n = blocked = 0
    with ThreadPoolExecutor(threads) as pool:
        try:
            while not stop.is_set():
                while len(running) < threads * 2 and (apn := next(queue, None)):
                    running.add(pool.submit(fetch, apn))
                if not running:
                    break
                finished, running = wait(running, timeout=0.5, return_when=FIRST_COMPLETED)
                for f in finished:
                    apn, status, body = f.result()
                    blocked = blocked + 1 if status == "blocked" else 0
                    if blocked >= MAX_BLOCKED_IN_A_ROW:
                        print(f"  still rate limited after retries ({blocked} parcels in a row); run again later")
                        stop.set()
                    if status in ("blocked", "skipped"):
                        continue    # retried next run
                    db.execute("INSERT OR REPLACE INTO raw VALUES (?, ?, ?, ?)",
                               (apn, status, zlib.compress(json.dumps(body).encode()),
                                datetime.now(timezone.utc).isoformat(timespec="seconds")))
                    db.commit()
                    n += 1
                    if n % 1000 == 0:
                        print(f"  {n:,}/{len(todo):,}", flush=True)
        except KeyboardInterrupt:
            print("  stopped; finished parcels are saved, run again to continue")
            stop.set()
    db.close()
    print(f"  saved {n:,}")


def parcel_list(county):
    """APNs from parcels.parquet."""
    path = (county.inventory_dir / "parcels.parquet").as_posix()
    return [r[0] for r in duckdb.execute(f"SELECT apn FROM '{path}' ORDER BY apn").fetchall()]
