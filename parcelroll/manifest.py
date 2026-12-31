"""manifest.json: one record per county build (code version, scrape completeness, files, field checks, ready)."""

import json
import subprocess
from datetime import datetime, timezone

import duckdb

from parcelroll import yearcheck

MIN_COMPLETE = 99.0    # % of the parcel list fetched before a build counts as ready (county.yaml publish.min_complete)


def code_version(root):
    """Git commit of the code that built the files, and whether it had uncommitted changes."""
    git = lambda *a: subprocess.run(["git", "-C", str(root), *a], capture_output=True, text=True).stdout.strip()
    try:
        return {"commit": git("rev-parse", "--short", "HEAD") or None,
                "dirty": bool(git("status", "--porcelain", "--untracked-files=no"))}
    except OSError:
        return {"commit": None, "dirty": None}


def apn_problems(folder, files):
    """APNs must be letters and digits only, and every file's APNs must be in parcels.parquet."""
    if "parcels" not in files:
        return []
    path = lambda name: f"read_parquet('{(folder / f'{name}.parquet').as_posix()}', hive_partitioning=false)"
    out = []
    for name in files:
        bad, orphan = duckdb.sql(f"""SELECT count(*) FILTER (NOT regexp_full_match(apn, '[0-9A-Za-z]+')),
            count(*) FILTER (apn NOT IN (SELECT apn FROM {path('parcels')})) FROM {path(name)}""").fetchall()[0]
        if bad:
            out.append(f"{name}: {bad:,} APNs with characters other than letters and digits")
        if orphan:
            out.append(f"{name}: {orphan:,} APNs not in parcels")
    return out


def run(county, fields):
    """Write curated/.../manifest.json from the curated files, raw/.../scrape.json and the fields rows."""
    folder, problems = county.folder("curated"), []
    files = {p.stem: duckdb.sql(f"SELECT count(*) FROM read_parquet('{p.as_posix()}', hive_partitioning=false)").fetchall()[0][0]
             for p in sorted(folder.glob("*.parquet")) if p.stem != "fields"}
    for name, rows in files.items():
        if not rows:
            problems.append(f"{name} is empty")
    problems += apn_problems(folder, files)
    problems += yearcheck.problems(county)

    scrape, path = None, county.raw_dir / "scrape.json"
    if path.exists():
        scrape = json.loads(path.read_text(encoding="utf-8"))
        need = county.get("publish.min_complete", MIN_COMPLETE)
        if scrape["complete_pct"] < need:
            problems.append(f"scrape {scrape['complete_pct']}% complete ({scrape['not_fetched']:,} of "
                            f"{scrape['expected']:,} parcels not fetched; need {need}%)")
    elif (county.raw_dir / "raw.db").exists():
        problems.append("no scrape record (run the scrape step again)")

    status = {}
    for r in fields:
        status.setdefault(r["status"], []).append(f"{r['file']}.{r['field']}")
    for kind in ("missing", "unexpected"):
        if status.get(kind):
            problems.append(f"{kind} fields: {', '.join(status[kind])}")
    if status.get("undeclared"):
        problems.append("fields not declared (no stm.yaml)")

    out = {"county": county.id, "year": county.year, "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "code": code_version(county.root), "scrape": scrape, "files": files,
           "fields": {k: len(v) for k, v in sorted(status.items())}, "ready": not problems, "problems": problems}
    (folder / "manifest.json").write_text(json.dumps(out, indent=2), encoding="utf-8")
    print("  READY" if not problems else "  NOT READY: " + "; ".join(problems))
    return out
