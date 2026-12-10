"""NASDAQ 2-stage incremental fetcher using yfinance, SEC EDGAR, and SQLite storage."""

import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import FinanceDataReader as fdr
import pandas as pd
import requests
import yfinance as yf

from pipeline.config import (
    FIN_START_DATE,
    SEC_USER_AGENT,
    STAGE2_TOP_N,
    US_EXCLUDE_KEYWORDS,
    US_EXCLUDE_SICS,
    US_SPECIAL_5TH_CHARS,
)
from pipeline.db import (
    build_market_records_from_db,
    get_all_ohlcv_bounds,
    get_inactive_tickers,
    load_financials_by_market,
    load_governance_by_market,
    mark_stock_inactive,
    upsert_financials,
    upsert_governance,
    upsert_ohlcv,
    upsert_stocks,
)
from pipeline.scorer import compute_price_metrics, safe_float, score_market

SEC_HEADERS = {"User-Agent": SEC_USER_AGENT, "Accept-Encoding": "gzip, deflate"}
_THREAD_LOCAL = threading.local()
_SEC_RATE_LOCK = threading.Lock()
_SEC_LAST_CALL = 0.0


def _get_sec_session() -> requests.Session:
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        sess.headers.update(SEC_HEADERS)
        _THREAD_LOCAL.session = sess
    return sess


def _sec_get_json(url: str) -> dict[str, Any]:
    global _SEC_LAST_CALL
    with _SEC_RATE_LOCK:
        elapsed = time.monotonic() - _SEC_LAST_CALL
        if elapsed < 0.13:
            time.sleep(0.13 - elapsed)
        _SEC_LAST_CALL = time.monotonic()
    resp = _get_sec_session().get(url, timeout=30)
    resp.raise_for_status()
    return resp.json()


def load_nasdaq_universe(limit: int | None = None) -> list[dict[str, Any]]:
    """Load NASDAQ common stock candidates mapped to SEC CIKs."""
    listing = fdr.StockListing("NASDAQ")
    tickers_json = _sec_get_json("https://www.sec.gov/files/company_tickers.json")
    ticker_to_cik = {
        str(row["ticker"]).upper(): int(row["cik_str"])
        for row in tickers_json.values()
        if row.get("ticker") and row.get("cik_str")
    }

    sym_col = "Symbol" if "Symbol" in listing.columns else "Code"
    df = listing.copy()
    df["Symbol"] = df[sym_col].astype(str).str.upper().str.strip()
    df = df[df["Symbol"].str.match(r"^[A-Z]{1,5}$", na=False)]
    df = df[~((df["Symbol"].str.len() == 5) & (df["Symbol"].str[-1].isin(US_SPECIAL_5TH_CHARS)))]
    for kw in US_EXCLUDE_KEYWORDS:
        df = df[~df["Name"].astype(str).str.contains(kw, case=False, na=False)]
    df = df[df["Symbol"].isin(ticker_to_cik)]

    rows = [
        {
            "market": "NASDAQ",
            "ticker": row["Symbol"],
            "name": str(row["Name"]),
            "cik": f"{ticker_to_cik[row['Symbol']]:010d}",
        }
        for _, row in df.iterrows()
    ]
    return rows[:limit] if limit is not None else rows


def _extract_us_annual_fact(
    facts: dict[str, Any],
    taxonomy: str,
    tags: tuple[str, ...],
    unit_key: str = "USD",
) -> dict[int, float]:
    tax_dict = facts.get("facts", {}).get(taxonomy, {})
    for tag in tags:
        units = tax_dict.get(tag, {}).get("units", {})
        entries = units.get(unit_key) or []
        if not entries:
            continue
        by_year: dict[int, tuple[str, float]] = {}
        for row in entries:
            if row.get("form") != "10-K":
                continue
            end_dt = str(row.get("end", ""))
            val = safe_float(row.get("val"))
            if len(end_dt) < 4 or val is None or end_dt < FIN_START_DATE:
                continue
            fp = row.get("fp", "")
            if fp and fp != "FY":
                continue
            yr = int(end_dt[:4])
            filed = str(row.get("filed", ""))
            if yr not in by_year or filed > by_year[yr][0]:
                by_year[yr] = (filed, val)
        if by_year:
            return {yr: v for yr, (_, v) in by_year.items()}
    return {}


def _extract_us_shares_map(facts: dict[str, Any]) -> dict[int, float]:
    shares_map = _extract_us_annual_fact(
        facts,
        "us-gaap",
        (
            "CommonStockSharesOutstanding",
            "WeightedAverageNumberOfDilutedSharesOutstanding",
            "WeightedAverageNumberOfSharesOutstandingBasic",
        ),
        unit_key="shares",
    )
    if not shares_map:
        shares_map = _extract_us_annual_fact(
            facts, "dei", ("EntityCommonStockSharesOutstanding",), unit_key="shares"
        )
    return {yr: v for yr, v in shares_map.items() if v > 0}


def extract_share_dilution_2y(
    facts: dict[str, Any],
    reverse_splits_2y: int | None = None,
) -> float | None:
    """Compute 2-year share dilution rate from 10-K share counts with anomaly guard."""
    positive = _extract_us_shares_map(facts)
    if len(positive) < 2:
        return None
    years = sorted(positive)
    base_yr = years[-3] if len(years) >= 3 else years[0]
    end_yr = years[-1]
    rate = (positive[end_yr] - positive[base_yr]) / positive[base_yr]
    if (reverse_splits_2y or 0) == 0 and rate <= -0.90:
        return None
    return round(rate, 4)


def _download_ohlcv_batches(
    symbols: list[str],
    start_date: str,
    end_date: str | None = None,
    batch_size: int = 50,
) -> dict[str, pd.DataFrame]:
    out: dict[str, pd.DataFrame] = {}
    yf_end = (pd.Timestamp(end_date) + pd.Timedelta(days=1)).strftime("%Y-%m-%d") if end_date else None
    for i in range(0, len(symbols), batch_size):
        batch = symbols[i : i + batch_size]
        try:
            raw = yf.download(
                batch,
                start=start_date,
                end=yf_end,
                auto_adjust=False,
                progress=False,
                group_by="ticker",
                threads=True,
            )
        except Exception as exc:
            print(f"[US] yfinance batch warn idx={i}: {exc}")
            continue
        if raw is None or raw.empty:
            continue
        if isinstance(raw.columns, pd.MultiIndex):
            lvl0 = set(raw.columns.get_level_values(0))
            for sym in batch:
                if sym in lvl0:
                    sub = raw[sym].dropna(how="all")
                    if not sub.empty:
                        out[sym] = sub
        elif len(batch) == 1:
            out[batch[0]] = raw.dropna(how="all")
    return out


def _parse_sec_governance(
    sub: dict[str, Any],
    start_date: str,
    end_date: str | None = None,
) -> dict[str, int]:
    recent = sub.get("filings", {}).get("recent", {})
    forms = recent.get("form", [])
    filing_dates = recent.get("filingDate", [])
    items_list = recent.get("items", [])

    nt_count = 0
    mezz_count = 0
    item_counts = {"3.01": 0, "4.01": 0, "4.02": 0, "5.02": 0}
    total_filings = 0

    for form, fdate, fitems in zip(forms, filing_dates, items_list):
        fdate_str = str(fdate)
        if fdate_str < start_date or (end_date and fdate_str > end_date):
            continue
        total_filings += 1
        form_str = str(form)
        if form_str.startswith("NT 10-"):
            nt_count += 1
        if form_str in ("S-3", "S-3ASR", "424B5"):
            mezz_count += 1
        if form_str.startswith("8-K"):
            tokens = fitems if isinstance(fitems, list) else str(fitems).split(",")
            token_set = {t.strip() for t in tokens}
            for key in item_counts:
                if key in token_set:
                    item_counts[key] += 1

    former_names_recent = [
        fn
        for fn in sub.get("formerNames", [])
        if str(fn.get("to", "")) >= start_date and (not end_date or str(fn.get("to", "")) <= end_date)
    ]
    return {
        "total_disclosures": total_filings,
        "audit_delist_hits": nt_count + item_counts["3.01"] + item_counts["4.01"] + item_counts["4.02"],
        "mgmt_change_hits": item_counts["5.02"],
        "mezzanine_dilution_hits": mezz_count,
        "name_purpose_hits": len(former_names_recent),
    }


def run_stage1_us(
    conn: sqlite3.Connection,
    start_date: str,
    end_date: str | None = None,
    limit: int | None = None,
) -> int:
    """Stage 1: increment NASDAQ OHLCV, SEC financials, and governance in SQLite."""
    universe = load_nasdaq_universe(limit=limit)
    inactive = get_inactive_tickers(conn, "NASDAQ")
    candidates = [u for u in universe if u["ticker"] not in inactive]

    # Incremental OHLCV download grouped into missing-front, missing-all, and missing-tail
    if end_date:
        target_end = end_date
    else:
        ny_now = datetime.now(ZoneInfo("America/New_York"))
        if ny_now.hour < 17:
            ny_now = ny_now - timedelta(days=1)
        target_end = ny_now.strftime("%Y-%m-%d")

    bounds_map = get_all_ohlcv_bounds(conn, "NASDAQ")
    need_full: list[str] = []
    need_front: dict[str, list[str]] = {}
    need_tail: dict[str, list[str]] = {}

    for u in candidates:
        sym = u["ticker"]
        b = bounds_map.get(sym)
        if b is None:
            need_full.append(sym)
        else:
            min_d, max_d = b
            if (pd.Timestamp(min_d) - pd.Timestamp(start_date)).days > 4:
                prev_day = (pd.Timestamp(min_d) - pd.Timedelta(days=1)).strftime("%Y-%m-%d")
                if start_date <= prev_day:
                    need_front.setdefault(prev_day, []).append(sym)
            if max_d < target_end:
                next_day = (pd.Timestamp(max_d) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
                if next_day <= target_end:
                    need_tail.setdefault(next_day, []).append(sym)

    print(
        f"[US] OHLCV fetch plan: full={len(need_full)}, "
        f"front={sum(len(v) for v in need_front.values())}, "
        f"tail={sum(len(v) for v in need_tail.values())} (total candidates={len(candidates)})"
    )
    if need_full:
        for sym, df in _download_ohlcv_batches(need_full, start_date, end_date).items():
            upsert_ohlcv(conn, "NASDAQ", sym, df)
    for prev_end, syms in need_front.items():
        for sym, df in _download_ohlcv_batches(syms, start_date, prev_end).items():
            upsert_ohlcv(conn, "NASDAQ", sym, df)
    for next_start, syms in need_tail.items():
        for sym, df in _download_ohlcv_batches(syms, next_start, end_date).items():
            upsert_ohlcv(conn, "NASDAQ", sym, df)

    # Filter active trading tickers from DB OHLCV before hitting SEC API
    cutoff_recent = (
        pd.Timestamp(target_end) - pd.Timedelta(days=14)
    ).strftime("%Y-%m-%d")
    bounds_after = get_all_ohlcv_bounds(conn, "NASDAQ")
    existing_gov = load_governance_by_market(conn, "NASDAQ", start_date)
    existing_fin = load_financials_by_market(conn, "NASDAQ")

    active_candidates: list[dict[str, Any]] = []
    for u in candidates:
        sym = u["ticker"]
        b = bounds_after.get(sym)
        if not b or b[1] < cutoff_recent:
            continue
        active_candidates.append(u)

    pending_sec = [u for u in active_candidates if not (u["ticker"] in existing_gov and u["ticker"] in existing_fin)]
    print(f"[US] Fetching SEC filings/facts for {len(pending_sec)}/{len(active_candidates)} tickers...")

    def _fetch_sec_bundle(item: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any] | None]:
        cik_pad = item["cik"]
        try:
            sub = _sec_get_json(f"https://data.sec.gov/submissions/CIK{cik_pad}.json")
        except Exception:
            return item, None, None
        forms = sub.get("filings", {}).get("recent", {}).get("form", [])
        if "20-F" in forms or "10-K" not in forms or str(sub.get("sic", "")).strip() in US_EXCLUDE_SICS:
            return item, sub, None
        facts: dict[str, Any] = {}
        if item["ticker"] not in existing_fin:
            try:
                facts = _sec_get_json(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik_pad}.json")
            except Exception:
                facts = {}
        return item, sub, facts

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(_fetch_sec_bundle, item) for item in pending_sec]
        for idx, fut in enumerate(as_completed(futures), start=1):
            item, sub, facts = fut.result()
            sym = item["ticker"]
            cik_pad = item["cik"]
            if sub is None:
                continue
            if facts is None:
                mark_stock_inactive(conn, "NASDAQ", sym, sub.get("name") or item["name"], cik_pad)
                continue

            upsert_stocks(
                conn,
                [
                    {
                        "market": "NASDAQ",
                        "ticker": sym,
                        "name": sub.get("name") or item["name"],
                        "cik": cik_pad,
                        "is_active": 1,
                    }
                ],
            )

            if sym not in existing_fin:
                op_inc = _extract_us_annual_fact(
                    facts,
                    "us-gaap",
                    (
                        "OperatingIncomeLoss",
                        "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
                    ),
                )
                net_inc = _extract_us_annual_fact(facts, "us-gaap", ("NetIncomeLoss", "ProfitLoss"))
                equity_map = _extract_us_annual_fact(
                    facts,
                    "us-gaap",
                    ("StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"),
                )
                liab_map = _extract_us_annual_fact(facts, "us-gaap", ("Liabilities",))
                assets_map = _extract_us_annual_fact(facts, "us-gaap", ("Assets",))
                shares_map = _extract_us_shares_map(facts)

                all_yrs = sorted(set(op_inc) | set(net_inc) | set(equity_map) | set(assets_map) | set(shares_map))
                fin_rows = [
                    {
                        "market": "NASDAQ",
                        "ticker": sym,
                        "fiscal_year": yr,
                        "operating_income": op_inc.get(yr),
                        "net_income": net_inc.get(yr),
                        "capital_stock": None,
                        "equity": equity_map.get(yr),
                        "liabilities": liab_map.get(yr),
                        "assets": assets_map.get(yr),
                        "shares": shares_map.get(yr),
                    }
                    for yr in all_yrs
                ]
                upsert_financials(conn, fin_rows)

            if sym not in existing_gov:
                gov = _parse_sec_governance(sub, start_date, end_date)
                upsert_governance(
                    conn,
                    {
                        "market": "NASDAQ",
                        "ticker": sym,
                        "start_date": start_date,
                        **gov,
                        "share_dilution_2y": extract_share_dilution_2y(facts) if facts else None,
                    },
                )

            if idx % 200 == 0 or idx == len(pending_sec):
                print(f"[US] SEC progress: {idx}/{len(pending_sec)}")

    records = build_market_records_from_db(conn, "NASDAQ", start_date, end_date)
    return len(records)


def run_stage2_us(
    conn: sqlite3.Connection,
    start_date: str,
    end_date: str | None = None,
    top_n: int = STAGE2_TOP_N,
) -> int:
    """Stage 2: enrich top_n NASDAQ stocks with 2y reverse split counts from yfinance."""
    records = build_market_records_from_db(conn, "NASDAQ", start_date, end_date)
    prelim = score_market(records)[:top_n]
    existing_gov = load_governance_by_market(conn, "NASDAQ", start_date)

    pending = [
        r
        for r in prelim
        if existing_gov.get(r["ticker"], {}).get("reverse_splits_2y") is None
    ]
    if not pending:
        print(f"[US] Stage 2 already cached in DB for all {len(prelim)} candidates")
        return len(prelim)

    existing_fin = load_financials_by_market(conn, "NASDAQ")
    print(f"[US] Stage 2 enriching splits for {len(pending)}/{len(prelim)} candidates...")
    for idx, rec in enumerate(pending, start=1):
        sym = rec["ticker"]
        rev_splits_2y = 0
        try:
            splits = yf.Ticker(sym).splits
            if splits is not None and not splits.empty:
                cutoff = pd.Timestamp.now(tz=splits.index.tz) - pd.Timedelta(days=730)
                rev_splits_2y = int(((splits.index >= cutoff) & (splits > 0) & (splits < 1.0)).sum())
        except Exception as exc:
            print(f"[US] stage2 splits warn {sym}: {exc}")

        gov_base = existing_gov.get(sym, {})
        dilution_2y = gov_base.get("share_dilution_2y")
        yearly_fin = existing_fin.get(sym, {})
        share_yrs = sorted(yr for yr, f in yearly_fin.items() if f.get("shares") and f["shares"] > 0)
        if len(share_yrs) >= 2:
            base_sh = yearly_fin[share_yrs[-3] if len(share_yrs) >= 3 else share_yrs[0]]["shares"]
            end_sh = yearly_fin[share_yrs[-1]]["shares"]
            if base_sh and base_sh > 0:
                rate = (end_sh - base_sh) / base_sh
                dilution_2y = None if (rev_splits_2y == 0 and rate <= -0.90) else round(rate, 4)

        upsert_governance(
            conn,
            {
                "market": "NASDAQ",
                "ticker": sym,
                "start_date": start_date,
                "total_disclosures": gov_base.get("total_disclosures", 0),
                "audit_delist_hits": gov_base.get("audit_delist_hits", 0),
                "mgmt_change_hits": gov_base.get("mgmt_change_hits", 0),
                "mezzanine_dilution_hits": gov_base.get("mezzanine_dilution_hits", 0),
                "name_purpose_hits": gov_base.get("name_purpose_hits", 0),
                "reverse_splits_2y": rev_splits_2y,
                "share_dilution_2y": dilution_2y,
            },
        )
        if idx % 50 == 0 or idx == len(pending):
            print(f"[US] Stage 2 progress: {idx}/{len(pending)}")

    return len(prelim)
