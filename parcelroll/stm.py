"""stm.xlsx: the source-to-target mappings of all counties, an overview sheet and one sheet per county."""

from openpyxl import Workbook
from openpyxl.styles import Font
from openpyxl.utils import get_column_letter

from parcelroll.config import REPO_ROOT, data_root, get_county

COLUMNS = ["county", "file", "rows", "field", "source", "source_detail", "source_field", "rule", "fallback"]


def rows(county):
    """One row per curated column of the county's stm.yaml."""
    sources = county.stm.get("sources", {})
    return [{"county": county.id, "file": name, "rows": spec.get("rows"), "field": col, "source": m.get("source"),
             "source_detail": sources.get(m.get("source")), "source_field": m.get("field"), "rule": m.get("rule"),
             "fallback": m.get("fallback")}
            for name, spec in county.stm.items() if name != "sources" for col, m in spec["fields"].items()]


def counties(root=REPO_ROOT):
    return [get_county(f"{p.parent.parent.name}/{p.parent.name}", root=root)
            for p in sorted((root / "scrapers").glob("*/*/stm.yaml"))]


def sheet(wb, title, records):
    ws = wb.create_sheet(title[:31])
    ws.append(COLUMNS)
    for r in records:
        ws.append([r[c] for c in COLUMNS])
    for cell in ws[1]:
        cell.font = Font(bold=True)
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    for i, c in enumerate(COLUMNS, 1):
        width = max(len(str(r[c] or "")) for r in records + [dict.fromkeys(COLUMNS, c)])
        ws.column_dimensions[get_column_letter(i)].width = min(width + 2, 60)


def write(path=None, root=REPO_ROOT):
    path = path or data_root() / "curated" / "stm.xlsx"
    all_counties = counties(root)
    wb = Workbook()
    wb.remove(wb.active)
    sheet(wb, "overview", [r for c in all_counties for r in rows(c)])
    for c in all_counties:
        sheet(wb, f"{c.state} {c.county}", rows(c))
    path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(path)
    print(f"  {len(all_counties)} counties -> {path}")
    return path
