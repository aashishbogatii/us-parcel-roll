"""Per-parcel scraping loop used by the county scrapers: rate limit, pause on blocks, raw.db, retries."""

import json
import sqlite3
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

BLOCKED = {403, 429, 503}    # HTTP codes that mean the site is limiting us
PAUSE = 300                  # seconds all requests wait after a block
RETRY_ROUNDS = 3             # errors are fetched again at the end of a run
MAX_THREADS = 100
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0 Safari/537.36"


def browser_session():
    """requests.Session with a browser User-Agent."""
    s = requests.Session()
    s.headers["User-Agent"] = UA
    return s


def scrape_parcels(county, apns, fetch, new_session=browser_session, limit=None):
    """Fetch every APN not yet in raw.db at scrape.rate requests per second (all threads together).

    fetch(session, apn) -> (status, body): 'ok', 'no_data', 'no_bill' or 'error', with a text body or None.
    'blocked' pauses all requests (scrape.pause_minutes, default PAUSE) and lowers the rate once per block; it keeps
    pausing and retrying until the block lifts, up to scrape.max_block_minutes (default 120), then stops.
    After each batch (about a minute): 5%+ errors slows the rate to 70%; 50%+ errors pauses PAUSE seconds.
    Each thread has its own session from new_session(). scrape.threads overrides the thread count.
    """
    rate = county.get("scrape.rate")
    if not rate:
        raise SystemExit("set scrape.rate (requests per second) in county.yaml")
    db = sqlite3.connect(county.raw_dir / "raw.db")
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("CREATE TABLE IF NOT EXISTS raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    done = {r[0] for r in db.execute("SELECT apn FROM raw WHERE status != 'error'")}
    todo = [a for a in apns if a not in done][:limit]
    threads = county.get("scrape.threads") or min(MAX_THREADS, max(4, int(rate * 10)))    # enough for 10 s answers
    print(f"  {len(apns):,} parcels, {len(todo):,} to fetch at {rate} req/s")
    local, lock, stop = threading.local(), threading.Lock(), threading.Event()
    pause = (county.get("scrape.pause_minutes") or PAUSE / 60) * 60
    max_block = county.get("scrape.max_block_minutes", 120) * 60
    t = {"turn": 0.0, "paused_until": 0.0, "rate": rate, "bad_batches": 0, "block_since": None, "blocked": False}

    def wait_turn():
        """Requests go out 1/rate seconds apart, all threads together, and not during a pause."""
        with lock:
            turn = max(t["turn"], time.monotonic())
            t["turn"] = turn + 1 / t["rate"]
        stop.wait(max(0.0, turn - time.monotonic()))
        stop.wait(max(0.0, t["paused_until"] - time.monotonic()))

    def pause_all(reason="blocked"):
        """No requests for a while; the first pause of a block also lowers the rate to 70%."""
        with lock:
            now = time.monotonic()
            if t["paused_until"] < now:    # a new pause
                if reason == "blocked" and t["block_since"] is None:
                    t["block_since"] = now
                    t["rate"] = max(0.5, round(t["rate"] * 0.7, 1))
                if reason == "blocked" and now - t["block_since"] > max_block:
                    print(f"  WARNING: still blocked after {max_block // 60:.0f} min; stopping. Run again later.", flush=True)
                    stop.set()
                    return
                blocked_for = f", blocked {(now - t['block_since']) // 60:.0f} min so far" if reason == "blocked" else ""
                print(f"  {reason}: all requests pause {pause // 60} min, then {t['rate']} req/s{blocked_for}", flush=True)
            t["paused_until"] = now + pause
            t["turn"] = max(t["turn"], t["paused_until"])

    def check_errors(errors, n):
        """Many errors in the last batch: slow down (5%+) or pause (50%+); 3 such pauses in a row stop the run.
        Small batches (retries) are skipped."""
        if n < 50:
            return
        t["bad_batches"] = t["bad_batches"] + 1 if errors >= n / 2 else 0
        if t["bad_batches"] >= 3:
            print("  WARNING: 3 batches in a row with 50%+ errors; stopping (site down?). Run again later.", flush=True)
            stop.set()
        elif errors >= n / 2:
            pause_all(f"{errors / n:.0%} errors in the last batch")
        elif errors >= n / 20:
            t["rate"] = max(0.5, round(t["rate"] * 0.7, 1))
            print(f"  {errors / n:.0%} errors in the last batch: slowing to {t['rate']} req/s", flush=True)

    def one(apn):
        wait_turn()
        if stop.is_set():
            return apn, None, None
        try:
            if not hasattr(local, "session"):
                local.session = new_session()
            status, body = fetch(local.session, apn)
        except Exception as e:
            status, body = "error", str(e)
        if status == "blocked":
            t["blocked"] = True
            pause_all()
            status = "error"
        return apn, status, body

    def run(apns):
        with ThreadPoolExecutor(threads) as pool:
            try:
                queue, i = list(apns), 0
                while queue:
                    n = max(50, int(t["rate"] * 60))    # about a minute of requests
                    batch, queue = queue[:n], queue[n:]
                    errors, failed, t["blocked"] = 0, [], False
                    for apn, status, body in pool.map(one, batch):
                        if status:
                            errors += status == "error"
                            if status == "error":
                                failed.append(apn)
                            db.execute("INSERT OR REPLACE INTO raw VALUES (?, ?, ?, ?)",
                                       (apn, status, zlib.compress(body.encode()) if body else None,
                                        datetime.now(timezone.utc).isoformat(timespec="seconds")))
                    db.commit()
                    i += len(batch) - (len(failed) if t["blocked"] else 0)
                    print(f"  {i:,}/{len(apns):,}", flush=True)
                    if stop.is_set():
                        break
                    if t["blocked"]:    # blocked parcels go back to the front; blocks don't count as failures
                        queue = failed + queue
                        continue
                    t["block_since"] = None
                    check_errors(errors, len(batch))
                    if stop.is_set():
                        break
            except KeyboardInterrupt:
                db.commit()
                print("  stopped; run again to continue")
                stop.set()

    run(todo)
    for i in range(RETRY_ROUNDS):
        errors = [r[0] for r in db.execute("SELECT apn FROM raw WHERE status = 'error'")]
        if stop.is_set() or not errors:
            break
        print(f"  retry {i + 1}/{RETRY_ROUNDS}: {len(errors):,} errors")
        run(errors)
    left = db.execute("SELECT count(*) FROM raw WHERE status = 'error'").fetchone()[0]
    print(f"  WARNING: {left:,} parcels not fetched (run scrape again to retry)" if left else "  done")
    db.close()
    record(county, apns, stopped=stop.is_set())


def record(county, apns, stopped=False):
    """raw/.../scrape.json: how many of the parcel list raw.db holds, by status (read by the build manifest)."""
    db = sqlite3.connect(county.raw_dir / "raw.db")
    db.execute("CREATE TEMP TABLE wanted (apn TEXT PRIMARY KEY)")
    db.executemany("INSERT OR IGNORE INTO wanted VALUES (?)", ((a,) for a in apns))
    statuses = dict(db.execute("SELECT status, count(*) FROM raw JOIN wanted USING (apn) GROUP BY status ORDER BY status"))
    expected = db.execute("SELECT count(*) FROM wanted").fetchone()[0]
    db.close()
    fetched = sum(n for s, n in statuses.items() if s != "error")
    out = {"finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "expected": expected,
           "fetched": fetched, "not_fetched": expected - fetched, "statuses": statuses,
           "complete_pct": round(100 * fetched / expected, 2) if expected else 100.0, "stopped": stopped}
    (county.raw_dir / "scrape.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    return out
