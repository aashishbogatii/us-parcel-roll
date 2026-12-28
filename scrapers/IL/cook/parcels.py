"""Cook County open data (Socrata API) -> raw/<dataset>.parquet, plus the Assessor's class code list.

Values (mailed / certified / board), parcels, addresses, characteristics and sales. Everything is saved
as text, exactly as the API gives it; the parser turns it into numbers.
"""

import csv
import io
import time
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import requests

UA = {"User-Agent": "Mozilla/5.0"}


def get(url, **params):
    """GET, retrying errors and dropped connections (the API sometimes closes the connection)."""
    for attempt in range(6):
        try:
            r = requests.get(url, params=params, headers=UA, timeout=600)
            if r.status_code == 200:
                return r
            error = f"HTTP {r.status_code}: {r.text[:300]}"
        except requests.RequestException as e:
            error = str(e)
        if attempt == 5:
            raise RuntimeError(f"{url}: {error}")
        time.sleep(5 * 2 ** attempt)


def download(county, name, spec):
    """One dataset -> raw/<name>.parquet (all text columns), in pages of page_size rows."""
    base = county.get("open_data")
    meta = get(f"{base}/api/views/{spec['id']}.json").json()
    types = {c["fieldName"]: c["dataTypeName"] for c in meta["columns"]}
    where = None
    if spec.get("by_year"):
        where = f"year = {county.year}" if types.get("year") == "number" else f"year = '{county.year}'"
    columns = [c.strip() for c in spec.get("columns", "").split(",") if c.strip()]
    exclude = {c.strip() for c in spec.get("exclude", "").split(",") if c.strip()}
    if exclude:
        columns = [c["fieldName"] for c in meta["columns"]
                   if not c["fieldName"].startswith(":") and c["fieldName"] not in exclude]
    select = ", ".join(columns) if columns else None
    url = f"{base}/resource/{spec['id']}"
    count = get(f"{url}.json", **{"$select": "count(*) AS n", **({"$where": where} if where else {})}).json()
    n, page = int(count[0]["n"]), county.get("page_size", 50000)
    print(f"  {name} ({spec['id']}): {n:,} rows", flush=True)

    def fetch(offset):
        params = {"$order": ":id", "$limit": page, "$offset": offset}
        if where:
            params["$where"] = where
        if select:
            params["$select"] = select
        return get(f"{url}.csv", **params).content

    out = county.raw_dir / f"{name}.parquet"
    writer, done = None, 0
    with ThreadPoolExecutor(4) as pool:
        for content in pool.map(fetch, range(0, n, page)):
            header = next(csv.reader(io.StringIO(content.split(b"\n", 1)[0].decode("utf-8"))))
            table = pacsv.read_csv(io.BytesIO(content), convert_options=pacsv.ConvertOptions(
                column_types={h: pa.string() for h in header}, strings_can_be_null=True))
            writer = writer or pq.ParquetWriter(out, table.schema, compression="zstd")
            writer.write_table(table)
            done += len(table)
            print(f"    {done:,}/{n:,}", flush=True)
    if writer:
        writer.close()
    if done != n:
        raise RuntimeError(f"{name}: got {done:,} rows, expected {n:,}; run again")
    print(f"  {done:,} rows -> {out}")


def run(county):
    for name, spec in county.get("datasets").items():
        download(county, name, spec)
    out = county.raw_dir / "class_dict.csv"
    out.write_bytes(get(county.get("class_dict_url")).content)
    print(f"  class codes -> {out}")
