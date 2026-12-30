"""Cook raw open data + raw.db (incentive-class market values) -> curated parcels, assessments_<stage>, characteristics, sales."""

import html
import json
import re
import sqlite3
import zlib

import duckdb
import pyarrow as pa

from parcelroll import schema

STAGES = {"mailed": "mailed", "certified": "certified", "final": "board"}    # stage: open data column prefix
PROCESS = {"CCAOVALUE": "mailed", "CCAOFINAL": "certified", "BORVALUE": "final"}    # site's process name: stage
CELL = re.compile(r"<td[^>]*>(.*?)</td>", re.S)
SIDE = re.compile(r'DataletSideHeading">([^<]*)</td>\s*<td[^>]*>([^<]*)</td>')
STORIES = {"1 Story": 1, "1.5 Story": 1.5, "2 Story": 2, "3 Story +": 3}
UNITS = {"None": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5, "Six": 6}


COMMERCIAL_COLUMNS = {    # commercial worksheet columns used for characteristics and lot size: (column, type)
    "apn": ("keypin", "pin"), "worksheet_year": ("year", "int"), "property_type": ("property_type_use", "text"),
    "grade": ("investmentrating", "grade"), "year_built": ("yearbuilt", "int"), "building_sqft": ("bldgsf", "num"),
    "land_sqft": ("landsf", "num"), "units": ("tot_units", "int"), "stories": ("stories", "num"),
}


def commercial_sql(source):
    """View 'commercial': the newest worksheet of each commercial property (key PIN), clean names and types."""
    cast = {"text": "{}", "pin": "replace({}, '-', '')", "int": "TRY_CAST(TRY_CAST({} AS DOUBLE) AS BIGINT)",
            "num": "TRY_CAST({} AS DOUBLE)", "grade": "upper(trim({}))"}
    columns = ", ".join(f"{cast[kind].format(col)} AS {name}" for name, (col, kind) in COMMERCIAL_COLUMNS.items())
    return f"""CREATE VIEW commercial AS
        SELECT {", ".join(COMMERCIAL_COLUMNS)} FROM (SELECT {columns} FROM {source})
        QUALIFY row_number() OVER (PARTITION BY apn ORDER BY worksheet_year DESC) = 1"""


def money(text):
    """'$1,209,001' -> 1209001.0; '' / '&nbsp;' -> None"""
    text = html.unescape(text or "").replace("$", "").replace(",", "").strip()
    try:
        return float(text)
    except ValueError:
        return None


def market_values(body, year):
    """raw.db body -> {stage: [land_mv, building_mv, total_mv]} for the roll year."""
    out, avs = {}, {}
    for row in body["summary"].split("<tr")[1:]:
        cells = [html.unescape(re.sub(r"<[^>]+>", "", c)).strip() for c in CELL.findall(row)]
        if len(cells) >= 6 and cells[0] == str(year) and cells[1] in PROCESS and PROCESS[cells[1]] not in out:
            stage = PROCESS[cells[1]]    # rows are newest first; keep the first per stage
            out[stage] = [None, None, money(cells[2])]
            avs[stage] = (money(cells[3]), money(cells[4]))
    detail = {k.strip(): html.unescape(v).strip() for k, v in SIDE.findall(body["current"])}
    current = PROCESS.get(detail.get("Process Name"))
    if detail.get("Tax Year") == str(year) and current in out:
        land, building = money(detail.get("Land MV")), money(detail.get("Building MV"))
        for stage, values in out.items():
            # the land / building split is only shown for the latest stage; it holds for stages with the same values
            if avs[stage] == avs[current] and values[2] == out[current][2]:
                values[0], values[1] = land, building
    return out


def scraped(county):
    """raw.db -> arrow table apn, stage, land, building, total (market values)."""
    rows = []
    path = county.raw_dir / "raw.db"
    if path.exists():
        db = sqlite3.connect(path)
        for apn, body in db.execute("SELECT apn, body FROM raw WHERE status = 'ok'"):
            for stage, (land, building, total) in market_values(json.loads(zlib.decompress(body)), county.year).items():
                rows.append({"apn": apn, "stage": stage, "land": land, "building": building, "total": total})
    else:
        print("  no raw.db: incentive classes get no market value (run scrape first)")
    return pa.Table.from_pylist(rows, pa.schema([("apn", pa.string()), ("stage", pa.string()), ("land", pa.float64()),
                                                 ("building", pa.float64()), ("total", pa.float64())]))


def arrow(con, sql):
    return con.sql(sql).to_arrow_table()


def run(county):
    # hive_partitioning off: folder names must never replace the files' own columns (e.g. year)
    raw = lambda name: f"read_parquet('{(county.raw_dir / f'{name}.parquet').as_posix()}', hive_partitioning = false)"
    fips = county.county_fips
    con = duckdb.connect()
    con.register("mv", scraped(county))
    # market value: AV / level for classes 1, 2, 3, 5; scraped for incentive classes; null for EX and RR
    level = "CASE left(class, 1) " + " ".join(f"WHEN '{d}' THEN {v}" for d, v in county.get("levels").items()) + " END"

    for stage, prefix in STAGES.items():
        num = lambda part: f"TRY_CAST({prefix}_{part} AS DOUBLE)"
        t = arrow(con, f"""
            SELECT a.apn, '{fips}' AS county_fips,
                   a.land AS land_assessed_value, a.building AS improvement_assessed_value,
                   a.total AS total_assessed_value,
                   coalesce(round(a.land / a.level), m.land) AS land_market_value,
                   coalesce(round(a.building / a.level), m.building) AS improvement_market_value,
                   coalesce(round(a.total / a.level), m.total) AS total_market_value,
                   a.hie AS home_improvement_exemption
            FROM (SELECT pin AS apn, {num('land')} AS land, {num('bldg')} AS building, {num('tot')} AS total,
                         {num('hie')} AS hie, {level} AS level
                  FROM {raw("assessed_values")} WHERE {prefix}_tot IS NOT NULL) a
            LEFT JOIN mv m ON m.apn = a.apn AND m.stage = '{stage}'
            ORDER BY a.apn""")
        schema.write(t, schema.ASSESSMENTS, county.curated(f"assessments_{stage}"))
        missing = con.sql(f"""SELECT count(*) FROM {raw("assessed_values")} a LEFT JOIN mv m ON m.apn = a.pin
            AND m.stage = '{stage}' WHERE {prefix}_tot IS NOT NULL AND m.total IS NULL
            AND left(class, 1) IN ({", ".join(f"'{d}'" for d in county.get("incentive_classes"))})""").fetchall()[0][0]
        if missing:
            print(f"  WARNING: {missing:,} incentive-class parcels have no {stage} market value (scrape incomplete)")

    con.execute(commercial_sql(raw("commercial")))

    classes = (county.raw_dir / "class_dict.csv").as_posix()
    schema.write(arrow(con, f"""
        SELECT u.pin AS apn, '{fips}' AS county_fips,
               CASE WHEN a.prop_address_full IS NOT NULL THEN concat_ws(', ', a.prop_address_full,
                    a.prop_address_city_name, 'IL ' || a.prop_address_zipcode_1) END AS address,
               TRY_CAST(u.lat AS DOUBLE) AS lat, TRY_CAST(u.lon AS DOUBLE) AS lon,
               coalesce(r.lot_sqft, c.land_sqft) AS lot_sqft, u.class AS land_use_code, d.class_desc AS land_use,
               u.tax_code AS tax_rate_area, u.nbhd_code AS neighborhood
        FROM (FROM {raw("parcel_universe")} QUALIFY row_number() OVER (PARTITION BY pin) = 1) u
        LEFT JOIN (FROM {raw("addresses")} QUALIFY row_number() OVER (PARTITION BY pin) = 1) a USING (pin)
        LEFT JOIN (SELECT pin, max(TRY_CAST(char_land_sf AS DOUBLE)) AS lot_sqft
                   FROM {raw("residential")} GROUP BY pin) r USING (pin)
        LEFT JOIN (SELECT apn AS pin, land_sqft FROM commercial) c USING (pin)
        LEFT JOIN read_csv('{classes}', all_varchar = true) d ON d.class_code = u.class
        ORDER BY apn"""), schema.PARCELS, county.curated("parcels"))

    con.execute(f"CREATE VIEW pins AS SELECT DISTINCT pin FROM {raw('parcel_universe')}")
    whole = lambda col: f"TRY_CAST(TRY_CAST({col} AS DOUBLE) AS BIGINT)"
    case = lambda col, mapping: f"CASE {col} " + " ".join(f"WHEN '{k}' THEN {v}" for k, v in mapping.items()) + " END"
    schema.write(arrow(con, f"""
        SELECT * FROM (
        SELECT pin AS apn, '{fips}' AS county_fips, {whole('card')} AS building_number,
               char_type_resd AS building_type, {whole('char_yrblt')} AS year_built,
               TRY_CAST(char_bldg_sf AS DOUBLE) AS living_area_sqft, TRY_CAST(char_beds AS DOUBLE) AS bedrooms,
               TRY_CAST(char_fbath AS DOUBLE) + 0.5 * coalesce(TRY_CAST(char_hbath AS DOUBLE), 0) AS bathrooms,
               {case('char_apts', UNITS)} AS units, {case('char_type_resd', STORIES)} AS stories,
               char_cnst_qlty AS grade, char_repair_cnd AS condition,
               TRY_CAST(regexp_extract(char_gar1_size, '([0-9.]+)', 1) AS DOUBLE) AS garage_spaces,
               char_bsmt AS basement_type, {whole('char_frpl')} AS fireplaces, {whole('char_rooms')} AS total_rooms,
               char_heat AS heating, char_air AS cooling, char_roof_cnst AS roof_type, char_ext_wall AS exterior_wall
        FROM {raw("residential")}
        UNION ALL BY NAME
        SELECT pin AS apn, '{fips}' AS county_fips, {whole('card')} AS building_number,
               'Condominium unit' AS building_type, {whole('char_yrblt')} AS year_built,
               TRY_CAST(char_unit_sf AS DOUBLE) AS living_area_sqft, TRY_CAST(char_bedrooms AS DOUBLE) AS bedrooms,
               TRY_CAST(char_full_baths AS DOUBLE) + 0.5 * coalesce(TRY_CAST(char_half_baths AS DOUBLE), 0) AS bathrooms,
               1 AS units
        FROM {raw("condos")}
        WHERE lower(coalesce(is_parking_space, 'false')) != 'true' AND lower(coalesce(is_common_area, 'false')) != 'true'
        UNION ALL BY NAME
        SELECT apn, '{fips}' AS county_fips, property_type AS building_type, year_built, building_sqft, units,
               grade, nullif(stories, 0) AS stories
        FROM commercial)
        WHERE apn IN (SELECT pin FROM pins)    -- current PINs only
        ORDER BY apn, building_number"""), schema.CHARACTERISTICS, county.curated("characteristics"))

    schema.write(arrow(con, f"""
        SELECT pin AS apn, '{fips}' AS county_fips, TRY_CAST(sale_date AS TIMESTAMP)::DATE AS sale_date,
               TRY_CAST(sale_price AS DOUBLE) AS sale_price, doc_no AS document_number,
               {whole('num_parcels_sale')} AS num_parcels, coalesce(mydec_deed_type, deed_type) AS deed_type
        FROM {raw("sales")}
        WHERE TRY_CAST(sale_price AS DOUBLE) > 0 AND pin IN (SELECT pin FROM pins)    -- priced sales of current PINs
        ORDER BY sale_date, document_number, apn"""), schema.SALES, county.curated("sales"))
