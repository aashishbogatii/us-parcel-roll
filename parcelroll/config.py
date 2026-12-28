"""County config, secrets and data paths."""

import importlib
import os
import sys
from dataclasses import dataclass, field, replace
from pathlib import Path

import pyarrow as pa
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]

# Columns of every curated assessment.parquet.
CURATED_SCHEMA = pa.schema(
    [("apn", pa.string()), ("county_fips", pa.string()), ("address", pa.string()),
     ("lat", pa.float64()), ("lon", pa.float64())]
    + [(name, pa.float64()) for name in (
        "land_assessed_value", "improvement_assessed_value", "other_assessed_value", "total_assessed_value",
        "land_market_value", "improvement_market_value", "total_market_value",
        "homeowner_exemption", "home_improvement_exemption", "other_exemption", "total_taxable_value", "total_tax")])


def load_env():
    """Load .env into the environment."""
    path = REPO_ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            key, sep, value = line.strip().partition("=")
            if sep and not key.startswith("#"):
                os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


def data_root():
    return Path(os.environ.get("DATA_ROOT") or REPO_ROOT / "data")


@dataclass(frozen=True)
class County:
    state: str          # "CA"
    county: str         # "orange"
    county_fips: str    # "06059"
    year: int           # roll year
    root: Path          # folder that contains scrapers/
    cfg: dict = field(repr=False)

    @property
    def id(self):
        return f"{self.state}/{self.county}"

    def get(self, dotted, default=None):
        """county.get("scrape.concurrency", 8)"""
        node = self.cfg
        for part in dotted.split("."):
            if not isinstance(node, dict) or node.get(part) is None:
                return default
            node = node[part]
        return node

    def secret(self, name):
        """Env var <STATE>_<COUNTY>_<NAME>, e.g. CA_EXAMPLE_API_KEY."""
        key = f"{self.state}_{self.county}_{name}".upper()
        value = os.environ.get(key, "").strip()
        if not value:
            raise SystemExit(f"{key} is not set; add it to .env")
        return value

    def module(self, name):
        """The county's own scraper.py / parser.py."""
        if str(self.root) not in sys.path:
            sys.path.insert(0, str(self.root))
        return importlib.import_module(f"scrapers.{self.state}.{self.county}.{name}")

    def folder(self, layer, by_year=True):
        """data/<layer>/state=CA/county=orange/year=2026/ (created if missing)."""
        path = data_root() / layer / f"state={self.state}" / f"county={self.county}"
        if by_year:
            path = path / f"year={self.year}"
        path.mkdir(parents=True, exist_ok=True)
        return path

    @property
    def inventory_dir(self):    # not by year
        return self.folder("inventory", by_year=False)

    @property
    def raw_dir(self):    # raw.db / raw.parquet
        return self.folder("raw")

    @property
    def curated_file(self):
        return self.folder("curated") / "assessment.parquet"

    def curated(self, name):
        """curated/.../year=2026/<name>.parquet, e.g. county.curated("parcels") (see schema.py)"""
        return self.folder("curated") / f"{name}.parquet"


def get_county(county_id, year=None, root=REPO_ROOT):
    """'CA/orange' -> County."""
    state, slug = county_id.strip("/").split("/")
    cfg = yaml.safe_load((root / "scrapers" / state.upper() / slug / "county.yaml").read_text(encoding="utf-8"))
    return County(str(cfg["state"]).upper(), str(cfg["county"]), str(cfg["county_fips"]).zfill(5),
                  int(year or cfg["year"]), root, cfg)
