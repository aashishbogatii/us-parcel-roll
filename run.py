"""python run.py --state IL --county cook: parcels, scrape, parse; logs to <DATA_ROOT>/logs/."""

import argparse
import sys
import traceback
from datetime import datetime

from parcelroll.cli import parse
from parcelroll.config import data_root, get_county, load_env


class Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, text):
        for s in self.streams:
            s.write(text)
            s.flush()

    def flush(self):
        for s in self.streams:
            s.flush()


def step(name, fn):
    print(f"-- {name} ({datetime.now():%Y-%m-%d %H:%M})", flush=True)
    try:
        fn()
        return True
    except Exception:
        print(f"ERROR in {name}:\n{traceback.format_exc()}", flush=True)
        return False


def main():
    load_env()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--state", required=True, help="e.g. IL")
    ap.add_argument("--county", required=True, help="e.g. cook (folder name under scrapers/<state>/)")
    ap.add_argument("--year", type=int, help="roll year (default: county.yaml)")
    ap.add_argument("--limit", type=int, help="scrape only this many (for a quick test)")
    args = ap.parse_args()

    county = get_county(f"{args.state.upper()}/{args.county.lower()}", args.year)
    logs = data_root() / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    log = open(logs / f"{county.state}_{county.county}.log", "a", encoding="utf-8")
    sys.stdout = sys.stderr = Tee(sys.__stdout__, log)
    print(f"== {county.id} year={county.year} started {datetime.now():%Y-%m-%d %H:%M}", flush=True)

    ok = True
    if (county.root / "scrapers" / county.state / county.county / "parcels.py").exists():
        ok = step("parcels", lambda: county.module("parcels").run(county))
    if ok:
        scraped = step("scrape", lambda: county.module("scraper").run(county, limit=args.limit))
        parsed = step("parse", lambda: parse(county))
        ok = scraped and parsed
    print(f"== {county.id} {'done' if ok else 'finished with errors'} {datetime.now():%Y-%m-%d %H:%M}", flush=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
