"""Project configuration and environment constants."""

import os
from pathlib import Path
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
DB_PATH = DATA_DIR / "junk.db"
OUTPUT_DIR = ROOT_DIR / "output"

load_dotenv(ROOT_DIR / ".env")

START_DATE = "2025-01-01"
FIN_START_DATE = "2022-01-01"

OPENDART_API_KEY = os.getenv("OPENDART_API_KEY", "").strip()
SEC_USER_AGENT = "KOSDAQ-NASDAQ-Junk-Tracker primenumbersam@gmail.com"

DART_FISCAL_YEARS = (2022, 2023, 2024, 2025)
STAGE2_TOP_N = 200

DEFAULT_WEIGHTS = {
    "price": 0.40,
    "financial": 0.40,
    "governance": 0.20,
}

KR_EXCLUDE_KEYWORDS = ("스팩", "SPAC", "리츠", "ETN", "ETF")
US_EXCLUDE_KEYWORDS = (
    "ETF",
    "TRUST",
    "FUND",
    "ACQUISITION",
    "SPAC",
    "REIT",
    "PREFERRED",
    "WARRANT",
    "UNIT",
    "RIGHTS",
)
# Exclude 5-letter NASDAQ suffixes for warrants/units/rights/bankruptcy/preferred/ADR classes
US_SPECIAL_5TH_CHARS = set("WURQPONMLZYF")
US_EXCLUDE_SICS = {"6798"}  # Real Estate Investment Trusts (REIT)
