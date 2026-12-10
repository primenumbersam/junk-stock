"""SQLite incremental storage for KOSDAQ vs NASDAQ junk stock tracking."""

import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

from pipeline.config import DB_PATH, DART_FISCAL_YEARS
from pipeline.scorer import compute_price_metrics, count_consecutive_losses, safe_float

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS stocks (
    market TEXT NOT NULL,
    ticker TEXT NOT NULL,
    name TEXT NOT NULL,
    cik TEXT,
    marcap REAL,
    stocks_current REAL,
    is_active INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (market, ticker)
);

CREATE TABLE IF NOT EXISTS daily_ohlcv (
    market TEXT NOT NULL,
    ticker TEXT NOT NULL,
    date TEXT NOT NULL,
    open REAL,
    high REAL,
    low REAL,
    close REAL,
    volume INTEGER,
    PRIMARY KEY (market, ticker, date)
);

CREATE TABLE IF NOT EXISTS financials (
    market TEXT NOT NULL,
    ticker TEXT NOT NULL,
    fiscal_year INTEGER NOT NULL,
    operating_income REAL,
    net_income REAL,
    capital_stock REAL,
    equity REAL,
    liabilities REAL,
    assets REAL,
    shares REAL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (market, ticker, fiscal_year)
);

CREATE TABLE IF NOT EXISTS governance_signals (
    market TEXT NOT NULL,
    ticker TEXT NOT NULL,
    start_date TEXT NOT NULL,
    total_disclosures INTEGER NOT NULL DEFAULT 0,
    audit_delist_hits INTEGER NOT NULL DEFAULT 0,
    mgmt_change_hits INTEGER NOT NULL DEFAULT 0,
    mezzanine_dilution_hits INTEGER NOT NULL DEFAULT 0,
    name_purpose_hits INTEGER NOT NULL DEFAULT 0,
    reverse_splits_2y INTEGER,
    share_dilution_2y REAL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (market, ticker, start_date)
);

CREATE TABLE IF NOT EXISTS score_snapshots (
    run_date TEXT NOT NULL,
    market TEXT NOT NULL,
    ticker TEXT NOT NULL,
    d_price REAL NOT NULL,
    d_financial REAL NOT NULL,
    d_governance REAL NOT NULL,
    total_score REAL NOT NULL,
    market_rank INTEGER NOT NULL,
    data_coverage REAL NOT NULL,
    PRIMARY KEY (run_date, market, ticker)
);
"""


def _now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


def init_db(db_path: Path = DB_PATH) -> sqlite3.Connection:
    """Open SQLite connection with WAL mode and ensure all tables exist."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.executescript(SCHEMA_SQL)
    conn.commit()
    return conn


def upsert_stocks(conn: sqlite3.Connection, rows: list[dict[str, Any]]) -> None:
    """Insert or update stock universe metadata."""
    if not rows:
        return
    now = _now_iso()
    params = [
        (
            r["market"],
            r["ticker"],
            r["name"],
            r.get("cik"),
            r.get("marcap"),
            r.get("stocks_current"),
            int(r.get("is_active", 1)),
            now,
        )
        for r in rows
    ]
    conn.executemany(
        """
        INSERT INTO stocks (market, ticker, name, cik, marcap, stocks_current, is_active, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(market, ticker) DO UPDATE SET
            name = excluded.name,
            cik = COALESCE(excluded.cik, stocks.cik),
            marcap = COALESCE(excluded.marcap, stocks.marcap),
            stocks_current = COALESCE(excluded.stocks_current, stocks.stocks_current),
            is_active = excluded.is_active,
            updated_at = excluded.updated_at
        """,
        params,
    )
    conn.commit()


def mark_stock_inactive(
    conn: sqlite3.Connection,
    market: str,
    ticker: str,
    name: str,
    cik: str | None = None,
) -> None:
    """Mark a stock as excluded/inactive so subsequent incremental runs skip it."""
    upsert_stocks(
        conn,
        [{"market": market, "ticker": ticker, "name": name, "cik": cik, "is_active": 0}],
    )


def get_inactive_tickers(conn: sqlite3.Connection, market: str) -> set[str]:
    """Return tickers previously marked inactive for the given market."""
    cur = conn.execute(
        "SELECT ticker FROM stocks WHERE market = ? AND is_active = 0",
        (market,),
    )
    return {row["ticker"] for row in cur.fetchall()}


def get_ohlcv_bounds(conn: sqlite3.Connection, market: str, ticker: str) -> tuple[str | None, str | None]:
    """Return (min_date, max_date) stored in daily_ohlcv for a stock."""
    row = conn.execute(
        "SELECT MIN(date) AS min_d, MAX(date) AS max_d FROM daily_ohlcv WHERE market = ? AND ticker = ?",
        (market, ticker),
    ).fetchone()
    if row is None:
        return None, None
    return row["min_d"], row["max_d"]


def get_all_ohlcv_bounds(conn: sqlite3.Connection, market: str) -> dict[str, tuple[str, str]]:
    """Return {ticker: (min_date, max_date)} for all tickers in a market."""
    cur = conn.execute(
        "SELECT ticker, MIN(date) AS min_d, MAX(date) AS max_d FROM daily_ohlcv WHERE market = ? GROUP BY ticker",
        (market,),
    )
    return {row["ticker"]: (row["min_d"], row["max_d"]) for row in cur.fetchall() if row["min_d"]}


def upsert_ohlcv(conn: sqlite3.Connection, market: str, ticker: str, df: pd.DataFrame) -> int:
    """Insert or replace daily OHLCV rows from DataFrame."""
    if df is None or df.empty or "Close" not in df.columns:
        return 0
    clean = df[df["Close"].notna() & (df["Close"] > 0)].copy()
    if clean.empty:
        return 0

    params = []
    for idx, row in clean.iterrows():
        dt = str(idx)[:10]
        vol = safe_float(row.get("Volume"))
        params.append((
            market,
            ticker,
            dt,
            safe_float(row.get("Open")),
            safe_float(row.get("High")),
            safe_float(row.get("Low")),
            safe_float(row.get("Close")),
            int(vol) if vol is not None else 0,
        ))
    conn.executemany(
        """
        INSERT INTO daily_ohlcv (market, ticker, date, open, high, low, close, volume)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(market, ticker, date) DO UPDATE SET
            open = excluded.open,
            high = excluded.high,
            low = excluded.low,
            close = excluded.close,
            volume = excluded.volume
        """,
        params,
    )
    conn.commit()
    return len(params)


def load_ohlcv_df(
    conn: sqlite3.Connection,
    market: str,
    ticker: str,
    start_date: str,
    end_date: str | None = None,
) -> pd.DataFrame:
    """Load daily OHLCV rows as a date-indexed DataFrame."""
    sql = "SELECT date, open, high, low, close, volume FROM daily_ohlcv WHERE market = ? AND ticker = ? AND date >= ?"
    params: list[Any] = [market, ticker, start_date]
    if end_date:
        sql += " AND date <= ?"
        params.append(end_date)
    sql += " ORDER BY date ASC"

    rows = conn.execute(sql, params).fetchall()
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(
        [dict(r) for r in rows],
    ).rename(
        columns={
            "open": "Open",
            "high": "High",
            "low": "Low",
            "close": "Close",
            "volume": "Volume",
        }
    )
    df["date"] = pd.to_datetime(df["date"])
    return df.set_index("date")


def upsert_financials(conn: sqlite3.Connection, rows: list[dict[str, Any]]) -> None:
    """Insert or update annual financial statement records."""
    if not rows:
        return
    now = _now_iso()
    params = [
        (
            r["market"],
            r["ticker"],
            int(r["fiscal_year"]),
            r.get("operating_income"),
            r.get("net_income"),
            r.get("capital_stock"),
            r.get("equity"),
            r.get("liabilities"),
            r.get("assets"),
            r.get("shares"),
            now,
        )
        for r in rows
    ]
    conn.executemany(
        """
        INSERT INTO financials (
            market, ticker, fiscal_year, operating_income, net_income,
            capital_stock, equity, liabilities, assets, shares, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(market, ticker, fiscal_year) DO UPDATE SET
            operating_income = COALESCE(excluded.operating_income, financials.operating_income),
            net_income = COALESCE(excluded.net_income, financials.net_income),
            capital_stock = COALESCE(excluded.capital_stock, financials.capital_stock),
            equity = COALESCE(excluded.equity, financials.equity),
            liabilities = COALESCE(excluded.liabilities, financials.liabilities),
            assets = COALESCE(excluded.assets, financials.assets),
            shares = COALESCE(excluded.shares, financials.shares),
            updated_at = excluded.updated_at
        """,
        params,
    )
    conn.commit()


def load_financials_by_market(
    conn: sqlite3.Connection,
    market: str,
) -> dict[str, dict[int, dict[str, Any]]]:
    """Return {ticker: {fiscal_year: {...}}} for a market."""
    cur = conn.execute("SELECT * FROM financials WHERE market = ?", (market,))
    out: dict[str, dict[int, dict[str, Any]]] = {}
    for row in cur.fetchall():
        t = row["ticker"]
        yr = int(row["fiscal_year"])
        out.setdefault(t, {})[yr] = {
            "operating_income": row["operating_income"],
            "net_income": row["net_income"],
            "capital_stock": row["capital_stock"],
            "equity": row["equity"],
            "liabilities": row["liabilities"],
            "assets": row["assets"],
            "shares": row["shares"],
        }
    return out


def upsert_governance(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    """Insert or update governance signal aggregates for (market, ticker, start_date)."""
    now = _now_iso()
    conn.execute(
        """
        INSERT INTO governance_signals (
            market, ticker, start_date, total_disclosures, audit_delist_hits,
            mgmt_change_hits, mezzanine_dilution_hits, name_purpose_hits,
            reverse_splits_2y, share_dilution_2y, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(market, ticker, start_date) DO UPDATE SET
            total_disclosures = excluded.total_disclosures,
            audit_delist_hits = excluded.audit_delist_hits,
            mgmt_change_hits = excluded.mgmt_change_hits,
            mezzanine_dilution_hits = excluded.mezzanine_dilution_hits,
            name_purpose_hits = excluded.name_purpose_hits,
            reverse_splits_2y = COALESCE(excluded.reverse_splits_2y, governance_signals.reverse_splits_2y),
            share_dilution_2y = COALESCE(excluded.share_dilution_2y, governance_signals.share_dilution_2y),
            updated_at = excluded.updated_at
        """,
        (
            row["market"],
            row["ticker"],
            row["start_date"],
            int(row.get("total_disclosures", 0)),
            int(row.get("audit_delist_hits", 0)),
            int(row.get("mgmt_change_hits", 0)),
            int(row.get("mezzanine_dilution_hits", 0)),
            int(row.get("name_purpose_hits", 0)),
            row.get("reverse_splits_2y"),
            row.get("share_dilution_2y"),
            now,
        ),
    )
    conn.commit()


def load_governance_by_market(
    conn: sqlite3.Connection,
    market: str,
    start_date: str,
) -> dict[str, dict[str, Any]]:
    """Return {ticker: governance_row} for (market, start_date)."""
    cur = conn.execute(
        "SELECT * FROM governance_signals WHERE market = ? AND start_date = ?",
        (market, start_date),
    )
    return {row["ticker"]: dict(row) for row in cur.fetchall()}


def upsert_score_snapshots(
    conn: sqlite3.Connection,
    run_date: str,
    ranked_records: list[dict[str, Any]],
) -> None:
    """Persist ranked 3D scores into score_snapshots."""
    if not ranked_records:
        return
    params = [
        (
            run_date,
            r["market"],
            r["ticker"],
            float(r["d_price"]),
            float(r["d_financial"]),
            float(r["d_governance"]),
            float(r["total_score"]),
            int(r["market_rank"]),
            float(r["data_coverage"]),
        )
        for r in ranked_records
    ]
    conn.executemany(
        """
        INSERT INTO score_snapshots (
            run_date, market, ticker, d_price, d_financial, d_governance,
            total_score, market_rank, data_coverage
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(run_date, market, ticker) DO UPDATE SET
            d_price = excluded.d_price,
            d_financial = excluded.d_financial,
            d_governance = excluded.d_governance,
            total_score = excluded.total_score,
            market_rank = excluded.market_rank,
            data_coverage = excluded.data_coverage
        """,
        params,
    )
    conn.commit()


def build_market_records_from_db(
    conn: sqlite3.Connection,
    market: str,
    start_date: str,
    end_date: str | None = None,
    min_ohlcv_days: int = 60,
) -> list[dict[str, Any]]:
    """Assemble scorer-ready stock records from SQLite tables."""
    penny_threshold = 1000.0 if market == "KOSDAQ" else 1.0
    stocks = conn.execute(
        "SELECT * FROM stocks WHERE market = ? AND is_active = 1",
        (market,),
    ).fetchall()
    fin_map = load_financials_by_market(conn, market)
    gov_map = load_governance_by_market(conn, market, start_date)

    records: list[dict[str, Any]] = []
    for st in stocks:
        ticker = st["ticker"]
        ohlcv_df = load_ohlcv_df(conn, market, ticker, start_date, end_date)
        price_metrics = compute_price_metrics(ohlcv_df, penny_threshold=penny_threshold)
        if price_metrics.get("ohlcv_days", 0) < min_ohlcv_days or price_metrics.get("latest_volume", 0) <= 0:
            continue

        gov_row = gov_map.get(ticker)
        if gov_row is not None and gov_row.get("reverse_splits_2y") is not None:
            price_metrics["reverse_splits_2y"] = gov_row["reverse_splits_2y"]

        yearly_fin = fin_map.get(ticker, {})
        years = sorted(yearly_fin.keys())
        recent_4y = years[-4:] if market == "NASDAQ" else list(DART_FISCAL_YEARS)
        op_series = [(yr, yearly_fin.get(yr, {}).get("operating_income")) for yr in recent_4y]
        net_series = [(yr, yearly_fin.get(yr, {}).get("net_income")) for yr in recent_4y]
        latest_yr = years[-1] if years else None
        latest_fin = yearly_fin.get(latest_yr, {}) if latest_yr else {}

        cap_stock = latest_fin.get("capital_stock")
        equity = latest_fin.get("equity")
        liab = latest_fin.get("liabilities")
        assets = latest_fin.get("assets")

        impairment_pct = None
        if market == "KOSDAQ" and cap_stock and cap_stock > 0 and equity is not None:
            impairment_pct = round(((cap_stock - equity) / cap_stock) * 100.0, 2)
        debt_ratio = round(liab / assets, 4) if liab is not None and assets and assets > 0 else None

        # Share dilution: prefer stored governance value, else derive from financials.shares
        share_dilution_2y = gov_row.get("share_dilution_2y") if gov_row else None
        if share_dilution_2y is None:
            share_yrs = sorted(yr for yr, f in yearly_fin.items() if f.get("shares") and f["shares"] > 0)
            if len(share_yrs) >= 2:
                base_sh = yearly_fin[share_yrs[-3] if len(share_yrs) >= 3 else share_yrs[0]]["shares"]
                end_sh = yearly_fin[share_yrs[-1]]["shares"]
                if base_sh and base_sh > 0:
                    rate = (end_sh - base_sh) / base_sh
                    rev_s = price_metrics.get("reverse_splits_2y") or 0
                    if not (rev_s == 0 and rate <= -0.90):
                        share_dilution_2y = round(rate, 4)

        gov_dict = {}
        if gov_row is not None:
            gov_dict = {
                "total_disclosures": gov_row["total_disclosures"],
                "audit_delist_hits": gov_row["audit_delist_hits"],
                "mgmt_change_hits": gov_row["mgmt_change_hits"],
                "mezzanine_dilution_hits": gov_row["mezzanine_dilution_hits"],
                "name_purpose_hits": gov_row["name_purpose_hits"],
            }

        records.append({
            "market": market,
            "ticker": ticker,
            "cik": st["cik"],
            "name": st["name"],
            "marcap": st["marcap"],
            "stocks_current": st["stocks_current"],
            "price": price_metrics,
            "financial": {
                "years_available": years,
                "consec_op_loss_years": count_consecutive_losses(op_series),
                "consec_net_loss_years": count_consecutive_losses(net_series),
                "capital_impairment_pct": impairment_pct,
                "debt_ratio": debt_ratio,
                "negative_equity": bool(equity is not None and equity < 0),
                "latest_equity": equity,
                "latest_operating_income": latest_fin.get("operating_income"),
                "latest_net_income": latest_fin.get("net_income"),
                "share_dilution_2y": share_dilution_2y,
            },
            "governance": gov_dict,
        })
    return records
