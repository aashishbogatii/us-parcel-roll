"""fields.parquet: how full each curated column is (observed), checked against county.yaml fields: (declared)."""

import duckdb
import pyarrow as pa

from parcelroll import schema

WIDTH = 110


def kind(name):
    """Curated file name -> its key in fields: (Cook's assessments_<stage> files share 'assessments')."""
    return "assessments" if name.startswith("assessments_") else name


def observe(county):
    """[{file, field, rows, filled}] for every curated file of the county."""
    con, out = duckdb.connect(), []
    for path in sorted(county.folder("curated").glob("*.parquet")):
        if path.stem == "fields":
            continue
        source = f"read_parquet('{path.as_posix()}', hive_partitioning=false)"
        columns = con.sql(f"DESCRIBE SELECT * FROM {source}").fetchall()
        counts = [f"count(nullif(trim(\"{c}\"), ''))" if t == "VARCHAR" else f"count(\"{c}\")" for c, t, *_ in columns]
        rows, *filled = con.sql(f"SELECT count(*), {', '.join(counts)} FROM {source}").fetchall()[0]
        out += [{"file": path.stem, "field": c, "rows": rows, "filled": n} for (c, *_), n in zip(columns, filled)]
    return out


def status(declared, filled):
    if declared is None:
        return "undeclared"
    if declared:
        return "ok" if filled else "missing"
    return "unexpected" if filled else "not_provided"


def run(county):
    """Write fields.parquet and warn when a declared field is empty or an undeclared one is filled."""
    fields = county.get("fields")
    rows = observe(county)
    for r in rows:
        listed = fields.get(kind(r["file"])) if fields else None
        r["declared"] = None if listed is None else r["field"] in listed
        r["filled_pct"] = round(100 * r["filled"] / r["rows"], 1) if r["rows"] else 0.0
        r["status"] = status(r["declared"], r["filled"])
        if r["status"] in ("missing", "unexpected"):
            print(f"  WARNING: {r['file']}.{r['field']} is {r['status']} "
                  f"({'declared but empty' if r['status'] == 'missing' else 'filled but not declared'})")
    if not fields:
        print(f"  no fields: in county.yaml; run: python -m parcelroll declare {county.id}")
    schema.write(pa.Table.from_pylist(rows, schema.FIELDS), schema.FIELDS, county.curated("fields"))
    return rows


def declare(county):
    """Print a fields: block for county.yaml from the filled columns of the current curated files."""
    found = {}
    for r in observe(county):
        if r["filled"]:
            found.setdefault(kind(r["file"]), [])
            if r["field"] not in found[kind(r["file"])]:
                found[kind(r["file"])].append(r["field"])
    lines = ["fields:                          # columns this county provides (python -m parcelroll declare)"]
    for name, cols in found.items():
        line = f"  {name}: ["
        for i, col in enumerate(cols):
            piece = col + (", " if i < len(cols) - 1 else "]")
            if len(line) + len(piece) > WIDTH:
                lines.append(line.rstrip())
                line = " " * (len(name) + 5)
            line += piece
        lines.append(line)
    print("\n".join(lines))
