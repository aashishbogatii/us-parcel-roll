"""Roll-year check for value sources without a year: a sample of curated values against a source that states the year.

county.yaml year_check: url, sample (parcels to compare, default 30), delay (seconds between lookups, default 3),
start_year (first roll year checked; earlier years were checked by hand).
The county's scraper.py provides year_values(county, session, apn) -> {"year", "land_assessed_value",
"improvement_assessed_value", "other_assessed_value", "exemptions"} for the county.yaml year, or for the year before
when that one is not out yet; None when the source has no record of the parcel.

Records of the county.yaml year: values must match (at most 10% of parcels may differ).
Records of the year before (new roll out, bills not yet): unchanged parcels rise by one inflation factor
(Prop 13, at most 2%), so most parcels must equal last year's value x one factor; equal to last year = old roll.
Result: curated/.../year_check.json; its problems make the build not ready.

Before a scrape (run.py), preflight() asks the source which roll it shows now, so a scrape for a year that is not out
yet is not started: the county's scraper.py provides source_years(county) -> set of roll years the source shows, or
current_values(county, session, apn) (yearcheck values from the source without a year), compared on a small sample
with year_values."""

import json
import random
import statistics
import time
from datetime import datetime, timezone

import duckdb
import requests

from parcelroll.scrape import UA

FIELDS = ("land_assessed_value", "improvement_assessed_value", "other_assessed_value", "exemptions")
VALUES = FIELDS[:3]
MAX_DIFFER = 0.10      # share of parcels whose values may differ from a bill of the same year
MIN_FACTOR = 0.60      # share of parcels that must follow the inflation factor
FACTORS = (0.98, 1.02)


def active(county):
    return bool(county.get("year_check")) and county.year >= county.get("year_check.start_year", 0)


def run(county):
    if not active(county):
        return None
    sample, delay = county.get("year_check.sample", 30), county.get("year_check.delay", 3)
    lookup = county.module("scraper").year_values
    path = county.curated("assessments").as_posix()
    candidates = duckdb.sql(f"""
        SELECT apn, coalesce(land_assessed_value, 0), coalesce(improvement_assessed_value, 0),
               coalesce(other_assessed_value, 0),
               coalesce(homeowner_exemption, 0) + coalesce(home_improvement_exemption, 0) + coalesce(other_exemption, 0)
        FROM read_parquet('{path}') WHERE total_assessed_value > 0 ORDER BY random() LIMIT {sample * 3}""").fetchall()
    s = requests.Session()
    s.headers["User-Agent"] = UA
    parcels, error = [], None
    for apn, *ours in candidates:
        if len(parcels) >= sample:
            break
        for attempt in range(5):
            try:
                theirs, error = lookup(county, s, apn), None
                break
            except requests.HTTPError as e:    # 429: the site's per-minute limit; wait for it to clear
                error = f"HTTPError: {e}"[:300]
                if e.response is None or e.response.status_code != 429:
                    break
                time.sleep(65)
            except Exception as e:
                error = f"{type(e).__name__}: {e}"[:300]
                break
        if error:
            break
        time.sleep(delay)
        if theirs is not None:    # no record there (exempt, unbilled): try another parcel
            parcels.append({"apn": apn, "year": theirs["year"], "ours": dict(zip(FIELDS, ours)),
                            "theirs": {f: theirs[f] for f in FIELDS}})
    return write(county, parcels, error)


def close(a, b):
    return abs(a - b) <= 0.5


def at_factor(p, f):
    """Every value equals last year's x f, within rounding of each component to the dollar."""
    return all(abs(p["ours"][k] - p["theirs"][k] * f) <= 2 for k in VALUES)


def factor(parcels):
    """The inflation factor most parcels share (median land ratio of parcels whose land and improvements rose alike)."""
    ratios = []
    for p in parcels:
        o, t = p["ours"], p["theirs"]
        if t["land_assessed_value"] > 0:
            r = o["land_assessed_value"] / t["land_assessed_value"]
            if FACTORS[0] <= r <= FACTORS[1] and r != 1 and (t["improvement_assessed_value"] == 0 or abs(
                    o["improvement_assessed_value"] / t["improvement_assessed_value"] - r) < 0.0005):
                ratios.append(r)
    return round(statistics.median(ratios), 5) if ratios else None


def evaluate(county, parcels):
    """-> (stage, summary, problems)"""
    same = [p for p in parcels if p["year"] == county.year]
    prior = [p for p in parcels if p["year"] == county.year - 1]
    other = [p for p in parcels if p not in same and p not in prior]
    problems = [f"{len(other)} parcels show roll year {sorted({p['year'] for p in other})}"] if other else []
    if len(same) >= len(prior):
        differ = [p["apn"] for p in same if not all(close(p["ours"][k], p["theirs"][k]) for k in FIELDS)]
        if same and len(differ) > MAX_DIFFER * len(same):
            problems.append(f"values differ from the {county.year} records on {len(differ)} of {len(same)} parcels "
                            f"({', '.join(differ[:10])})")
        return "same_year", {"compared": len(same), "differ": len(differ)}, problems
    unchanged = [p for p in prior if all(close(p["ours"][k], p["theirs"][k]) for k in VALUES)]
    f = factor(prior)
    following = [p for p in prior if f and at_factor(p, f)]
    summary = {"compared": len(prior), "unchanged": len(unchanged), "factor": f, "at_factor": len(following)}
    if len(unchanged) >= MIN_FACTOR * len(prior):
        problems.append(f"values equal the {county.year - 1} records on {len(unchanged)} of {len(prior)} parcels: "
                        f"the source still holds the {county.year - 1} roll")
    elif len(following) < MIN_FACTOR * len(prior):
        problems.append(f"{county.year - 1} records only: {len(following)} of {len(prior)} parcels follow one inflation "
                        f"factor ({f}); not shown to be the {county.year} roll")
    return "prior_year_factor", summary, problems


def write(county, parcels, error=None):
    sample = county.get("year_check.sample", 30)
    stage, summary, problems = evaluate(county, parcels)
    if error:
        problems.insert(0, f"year check stopped: {error}")
    if len(parcels) < sample:
        problems.insert(0, f"{len(parcels)} of {sample} parcels checked")
    problems = [f"year check: {p}" for p in problems]
    out = {"checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "year": county.year,
           "url": county.get("year_check.url"), "stage": stage, **summary, "passed": not problems,
           "problems": problems, "parcels": parcels}
    (county.folder("curated") / "year_check.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"  year check ({stage}): {json.dumps(summary)} -> {'passed' if not problems else 'FAILED: ' + '; '.join(problems)}")
    return out


def problems(county):
    """Manifest problems from year_check.json; none when the county has no active year check."""
    if not active(county):
        return []
    path = county.folder("curated") / "year_check.json"
    if not path.exists():
        return ["no year check (run parse again)"]
    return json.loads(path.read_text(encoding="utf-8"))["problems"]


def preflight(county, sample=10):
    """(passed, message) before the scrape; (None, reason) when the county has no pre-scrape check or it could not run
    (site down, no parcel list yet): the scrape goes ahead and the check after the build still applies."""
    mod = county.module("scraper")
    try:
        if hasattr(mod, "source_years"):
            years = sorted(mod.source_years(county))
            passed = county.year in years
            shown = ", ".join(map(str, years[-3:])) if years else "none"
            return passed, f"source shows roll year {'... ' if len(years) > 3 else ''}{shown}"
        if not (hasattr(mod, "current_values") and hasattr(mod, "year_values")):
            return None, "no pre-scrape year check for this county (checked after the build)"
        s = requests.Session()
        s.headers["User-Agent"] = UA
        apns = mod.parcel_list(county)
        parcels = []
        for apn in random.sample(apns, min(len(apns), sample * 3)):
            if len(parcels) >= sample:
                break
            ours = mod.current_values(county, s, apn)
            theirs = mod.year_values(county, s, apn) if ours else None
            time.sleep(county.get("year_check.delay", 3))
            if ours and theirs and sum(ours[f] for f in VALUES) > 0:
                parcels.append({"apn": apn, "year": theirs["year"], "ours": {f: ours[f] for f in FIELDS},
                                "theirs": {f: theirs[f] for f in FIELDS}})
        stage, summary, problems = evaluate(county, parcels)
        if len(parcels) < sample:
            problems.insert(0, f"{len(parcels)} of {sample} parcels compared")
        return not problems, f"{stage} {json.dumps(summary)}" + (f": {'; '.join(problems)}" if problems else "")
    except Exception as e:
        return None, f"pre-scrape year check could not run: {type(e).__name__}: {e}"[:300]


def spread(apns, n=3):
    """n parcel numbers spread over the list (for a source-year probe)."""
    return [apns[len(apns) * (i + 1) // (n + 1)] for i in range(n)] if apns else []
