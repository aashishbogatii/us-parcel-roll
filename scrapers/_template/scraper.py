"""<County> site -> raw.db."""

import sqlite3
import zlib

import requests

URL = "https://example.gov/parcel/{apn}"


def run(county, limit=None):
    apns = ["0001001", "0001002"]    # from parcels.parquet
    db = sqlite3.connect(county.raw_dir / "raw.db")
    db.execute("CREATE TABLE IF NOT EXISTS raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    done = {r[0] for r in db.execute("SELECT apn FROM raw")}
    for apn in [a for a in apns if a not in done][:limit]:
        r = requests.get(URL.format(apn=apn), timeout=30)
        with db:
            db.execute("INSERT OR REPLACE INTO raw VALUES (?, ?, ?, datetime('now'))",
                       (apn, "ok" if r.ok else "error", zlib.compress(r.content)))
    db.close()
