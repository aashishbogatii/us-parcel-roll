"""python run.py --state IL --county cook: parcels, scrape, parse; logs to <DATA_ROOT>/logs/."""

import argparse
import json
import subprocess
import sys
import traceback
from datetime import datetime

from parcelroll import notify, yearcheck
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


FAILED = []


def step(name, fn):
    print(f"-- {name} ({datetime.now():%Y-%m-%d %H:%M})", flush=True)
    try:
        fn()
        return True
    except Exception as e:
        print(f"ERROR in {name}:\n{traceback.format_exc()}", flush=True)
        FAILED.append(f"{name}: {type(e).__name__}: {e}"[:300])
        return False


def report(county):
    """Notify how the run ended: failed step, NOT READY problems, or READY."""
    path = county.folder("curated") / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    name = notify.label(county.id)
    if FAILED:
        notify.send(f"{name}: run failed", "\n".join(FAILED), "urgent")
    elif not manifest.get("ready"):
        problems = manifest.get("problems") or ["no build manifest"]
        notify.send(f"{name}: build complete, not ready", "\n".join(f"- {p}" for p in problems), "high")
    else:
        files = ", ".join(f"{file} {rows:,}" for file, rows in manifest.get("files", {}).items())
        notify.send(f"{name}: build complete, ready", f"All checks passed. Rows: {files}.")


def parse(county):
    """Parse in a new process, so code updated during a long scrape is used."""
    cmd = [sys.executable, "-X", "utf8", "-u", "-m", "parcelroll", "parse", county.id, "--year", str(county.year)]
    with subprocess.Popen(cmd, cwd=county.root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, encoding="utf-8", errors="replace") as p:
        last = ""
        for line in p.stdout:
            print(line, end="", flush=True)
            last = line.strip() or last
    if p.returncode:
        raise RuntimeError(f"parse exited with code {p.returncode}: {last}")


def main():
    load_env()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--state", required=True, help="e.g. IL")
    ap.add_argument("--county", required=True, help="e.g. cook (folder name under scrapers/<state>/)")
    ap.add_argument("--year", type=int, help="roll year (default: county.yaml)")
    ap.add_argument("--limit", type=int, help="scrape only this many (for a quick test)")
    ap.add_argument("--part", help="run only scrapers/<state>/<county>/<part>.py (a store kept apart from the build), "
                                   "logged to <ST>_<county>.<part>.log")
    args = ap.parse_args()

    county = get_county(f"{args.state.upper()}/{args.county.lower()}", args.year)
    logs = data_root() / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    name = f"{county.state}_{county.county}" + (f".{args.part}" if args.part else "")
    log = open(logs / f"{name}.log", "a", encoding="utf-8")
    sys.stdout = sys.stderr = Tee(sys.__stdout__, log)
    title = county.id + (f" {args.part}" if args.part else "")
    print(f"== {title} year={county.year} started {datetime.now():%Y-%m-%d %H:%M}", flush=True)
    if args.part:
        ok = step(args.part, lambda: county.module(args.part).run(county, limit=args.limit))
        print(f"== {title} {'done' if ok else 'finished with errors'} {datetime.now():%Y-%m-%d %H:%M}", flush=True)
        if FAILED:
            notify.send(f"{notify.label(name)}: run failed", "\n".join(FAILED), "urgent")
        sys.exit(0 if ok else 1)

    passed, message = yearcheck.preflight(county)
    print(f"-- year ({message})", flush=True)
    if passed is False:
        print(f"== {county.id} {county.year} roll not available; scrape not started {datetime.now():%Y-%m-%d %H:%M}", flush=True)
        notify.send(f"{notify.label(county.id)}: {county.year} roll not available",
                    f"The source does not show the {county.year} roll yet ({message}). The scrape was not started; "
                    f"run it again once the roll is published.", "high")
        sys.exit(0)
    ok = True
    if (county.root / "scrapers" / county.state / county.county / "parcels.py").exists():
        ok = step("parcels", lambda: county.module("parcels").run(county))
    if ok:
        scraped = step("scrape", lambda: county.module("scraper").run(county, limit=args.limit))
        parsed = step("parse", lambda: parse(county))
        ok = scraped and parsed
    print(f"== {county.id} {'done' if ok else 'finished with errors'} {datetime.now():%Y-%m-%d %H:%M}", flush=True)
    report(county)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
