"""Map server over curated parquet: python web/server.py"""

import json
import sys
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from parcelroll.config import data_root, load_env  # noqa: E402

load_env()                                          # DATA_ROOT from .env
DATA = data_root()
PARCELS = f"read_parquet('{(DATA / 'curated').as_posix()}/*/*/*/assessment.parquet', hive_partitioning=true)"
MAX_DOTS = 5000


def query(sql, params):
    con = duckdb.connect()
    cur = con.execute(sql, params)
    cols = [d[0] for d in cur.description]
    return cols, cur.fetchall()


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(ROOT / "web"), **kwargs)

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/dots":
            _, rows = query(f"""SELECT state, county, year, apn, lat, lon FROM {PARCELS}
                                WHERE lat BETWEEN ? AND ? AND lon BETWEEN ? AND ? LIMIT {MAX_DOTS + 1}""",
                            [float(q["minLat"]), float(q["maxLat"]), float(q["minLon"]), float(q["maxLon"])])
            self.send_json({"dots": rows[:MAX_DOTS], "more": len(rows) > MAX_DOTS})
        elif url.path == "/search":
            text = q.get("q", "").strip()
            digits = "".join(c for c in text if c.isalnum())
            plain_apn = "regexp_replace(apn, '[^0-9A-Za-z]', '', 'g')"        # '15-1338-24' -> '15133824'
            _, rows = query(f"""SELECT state, county, year, apn, address, lat, lon FROM {PARCELS}
                                WHERE {plain_apn} = ? OR address ILIKE ?
                                ORDER BY {plain_apn} != ?, address NOT ILIKE ?, address LIMIT 5""",   # APN first
                            [digits, f"%{text}%", digits, f"{text}%"])
            self.send_json(rows)
        elif url.path == "/parcel":
            cols, rows = query(f"SELECT * FROM {PARCELS} WHERE state = ? AND county = ? AND year = ? AND apn = ?",
                               [q["state"], q["county"], int(q["year"]), q["apn"]])
            self.send_json(dict(zip(cols, rows[0])) if rows else None)
        else:
            super().do_GET()                          # index.html

    def send_json(self, obj):
        body = json.dumps(obj, default=str).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    print(f"http://localhost:{port}")
    ThreadingHTTPServer(("", port), Handler).serve_forever()
