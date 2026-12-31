"""Per-parcel scraping loop used by the county scrapers: rate limit, pause on blocks, raw.db, retries."""

import json
import sqlite3
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

from parcelroll import notify

BLOCKED = {403, 429, 503}    # HTTP codes treated as a block or rate limit
PAUSE = 300                  # seconds all requests wait after a block
RETRY_ROUNDS = 3             # errors are fetched again at the end of a run
MAX_THREADS = 100
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0 Safari/537.36"


def browser_session():
    """requests.Session with a browser User-Agent."""
    s = requests.Session()
    s.headers["User-Agent"] = UA
    return s


def scrape_parcels(county, apns, fetch, new_session=browser_session, limit=None, name="raw"):
    """Fetch APNs missing from <name>.db at scrape.rate requests/s across all threads.
    fetch(session, apn) returns (status, body); status is ok, no_data, no_bill, error or blocked.
    name: raw (the build's raw.db + scrape.json) or another store kept apart from the build (<name>.db + <name>.json)."""
    rate = county.get("scrape.rate")
    if not rate:
        raise SystemExit("set scrape.rate (requests per second) in county.yaml")
    floor = min(0.5, rate)    # slowest rate after slowdowns
    db = sqlite3.connect(county.raw_dir / f"{name}.db")
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("CREATE TABLE IF NOT EXISTS raw (apn TEXT PRIMARY KEY, status TEXT, body BLOB, fetched_at TEXT)")
    done = {r[0] for r in db.execute("SELECT apn FROM raw WHERE status != 'error'")}
    todo = [a for a in apns if a not in done][:limit]
    threads = county.get("scrape.threads") or min(MAX_THREADS, max(4, int(rate * 10)))    # covers 10 s response times
    print(f"  {len(apns):,} parcels, {len(todo):,} to fetch at {rate} req/s")
    local, lock, stop = threading.local(), threading.Lock(), threading.Event()
    pause = (county.get("scrape.pause_minutes") or PAUSE / 60) * 60
    max_block = county.get("scrape.max_block_minutes", 120) * 60
    t = {"turn": 0.0, "paused_until": 0.0, "rate": rate, "bad_batches": 0, "block_since": None, "blocked": False}

    def wait_turn():
        """Space requests 1/rate seconds apart across threads; hold during a pause."""
        with lock:
            turn = max(t["turn"], time.monotonic())
            t["turn"] = turn + 1 / t["rate"]
        stop.wait(max(0.0, turn - time.monotonic()))
        stop.wait(max(0.0, t["paused_until"] - time.monotonic()))

    def pause_all(reason="blocked"):
        """Pause all requests; the first pause of a block also lowers the rate to 70%."""
        with lock:
            now = time.monotonic()
            if t["paused_until"] < now:    # a new pause
                if reason == "blocked" and t["block_since"] is None:
                    t["block_since"] = now
                    t["rate"] = max(floor, round(t["rate"] * 0.7, 2))
                    notify.send(f"{notify.label(county.id)}: scrape paused",
                                f"The source site is refusing requests. Retrying every {pause // 60:.0f} minutes "
                                f"for up to {max_block // 60:.0f} minutes.", "high")
                if reason == "blocked" and now - t["block_since"] > max_block:
                    print(f"  WARNING: still blocked after {max_block // 60:.0f} min; stopping. Run again later.", flush=True)
                    notify.send(f"{notify.label(county.id)}: scrape stopped",
                                f"The source site refused requests for {max_block // 60:.0f} minutes. Progress is saved; "
                                "rerun the scrape once the site is available.", "urgent")
                    stop.set()
                    return
                blocked_for = f", blocked {(now - t['block_since']) // 60:.0f} min so far" if reason == "blocked" else ""
                print(f"  {reason}: all requests pause {pause // 60} min, then {t['rate']} req/s{blocked_for}", flush=True)
            t["paused_until"] = now + pause
            t["turn"] = max(t["turn"], t["paused_until"])

    def check_errors(errors, n):
        """Slow to 70% at 5%+ batch errors, pause at 50%+; three consecutive 50%+ batches stop the run.
        Under 1% errors the rate rises back toward scrape.rate."""
        if n < 50:
            return
        t["bad_batches"] = t["bad_batches"] + 1 if errors >= n / 2 else 0
        if t["bad_batches"] >= 3:
            print("  WARNING: 3 batches in a row with 50%+ errors; stopping (site down?). Run again later.", flush=True)
            notify.send(f"{notify.label(county.id)}: scrape stopped",
                        "Three consecutive batches failed with 50% or more errors; the source site may be unavailable. "
                        "Progress is saved; rerun the scrape once the site is available.", "urgent")
            stop.set()
        elif errors >= n / 2:
            pause_all(f"{errors / n:.0%} errors in the last batch")
        elif errors >= n / 20:
            t["rate"] = max(floor, round(t["rate"] * 0.7, 2))
            print(f"  {errors / n:.0%} errors in the last batch: slowing to {t['rate']} req/s", flush=True)
        elif errors < n / 100 and t["rate"] < rate:
            t["rate"] = min(rate, round(t["rate"] / 0.7, 2))
            print(f"  {errors / n:.0%} errors in the last batch: back to {t['rate']} req/s", flush=True)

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
                    if t["block_since"] is not None:
                        notify.send(f"{notify.label(county.id)}: scrape resumed",
                                    f"Requests are succeeding again after {(time.monotonic() - t['block_since']) // 60:.0f} "
                                    f"minutes. Current rate: {t['rate']} requests per second.")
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
    db.close()
    left = record(county, apns, stopped=stop.is_set(), name=name)["not_fetched"]
    print(f"  WARNING: {left:,} parcels not fetched (run scrape again to continue)" if left else "  done")


def record(county, apns, stopped=False, name="raw"):
    """raw/.../scrape.json: how many of the parcel list raw.db holds, by status (read by the build manifest);
    <name>.json for another store."""
    db = sqlite3.connect(county.raw_dir / f"{name}.db")
    db.execute("CREATE TEMP TABLE wanted (apn TEXT PRIMARY KEY)")
    db.executemany("INSERT OR IGNORE INTO wanted VALUES (?)", ((a,) for a in apns))
    statuses = dict(db.execute("SELECT status, count(*) FROM raw JOIN wanted USING (apn) GROUP BY status ORDER BY status"))
    expected = db.execute("SELECT count(*) FROM wanted").fetchone()[0]
    db.close()
    fetched = sum(n for s, n in statuses.items() if s != "error")
    out = {"finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "expected": expected,
           "fetched": fetched, "not_fetched": expected - fetched, "statuses": statuses,
           "complete_pct": round(100 * fetched / expected, 2) if expected else 100.0, "stopped": stopped}
    (county.raw_dir / ("scrape.json" if name == "raw" else f"{name}.json")).write_text(json.dumps(out, indent=2), encoding="utf-8")
    return out
