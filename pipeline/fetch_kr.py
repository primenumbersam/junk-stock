"""KOSDAQ 2-stage incremental fetcher with parallel OHLCV and SQLite storage."""

import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Any

import FinanceDataReader as fdr
import pandas as pd
from opendartreader import OpenDartReader

from pipeline.config import (
    DART_FISCAL_YEARS,
    KR_EXCLUDE_KEYWORDS,
    OPENDART_API_KEY,
    STAGE2_TOP_N,
)
from pipeline.db import (
    build_market_records_from_db,
    get_all_ohlcv_bounds,
    load_financials_by_market,
    load_governance_by_market,
    upsert_financials,
    upsert_governance,
    upsert_ohlcv,
    upsert_stocks,
)
from pipeline.scorer import safe_float, score_market

KR_GOV_GROUPS = {
    "mgmt_change_hits": ("최대주주 변경", "대표이사 변경", "경영권 분쟁", "횡령", "배임"),
    "name_purpose_hits": ("상호변경", "정관"),
    "audit_delist_hits": ("불성실공시", "감사의견", "관리종목", "상장적격성"),
    "mezzanine_dilution_hits": ("전환사채", "신주인수권부사채", "유상증자"),
}


def load_kosdaq_universe(limit: int | None = None) -> list[dict[str, Any]]:
    """Load active KOSDAQ common stocks from FDR KRX-MARCAP."""
    listing = fdr.StockListing("KRX-MARCAP")
    market_col = "MarketId" if "MarketId" in listing.columns else "Market"
    df = listing[listing[market_col].isin(("KSQ", "KOSDAQ"))].copy()
    df["Code"] = df["Code"].astype(str).str.zfill(6)
    df["Close_num"] = pd.to_numeric(df["Close"], errors="coerce")
    df["Vol_num"] = pd.to_numeric(df["Volume"], errors="coerce")
    df["Stocks_num"] = pd.to_numeric(df.get("Stocks"), errors="coerce")
    df = df[(df["Close_num"] > 0) & (df["Vol_num"] > 0)]
    df = df[df["Code"].str.endswith("0")]
    for kw in KR_EXCLUDE_KEYWORDS:
        df = df[~df["Name"].astype(str).str.contains(kw, case=False, na=False)]

    rows = [
        {
            "market": "KOSDAQ",
            "ticker": row["Code"],
            "name": str(row["Name"]),
            "marcap": safe_float(row.get("Marcap")),
            "stocks_current": safe_float(row.get("Stocks_num")),
            "is_active": 1,
        }
        for _, row in df.iterrows()
    ]
    return rows[:limit] if limit is not None else rows


def _parse_single_fs_accounts(sub_df: pd.DataFrame) -> dict[str, float | None]:
    if sub_df is None or sub_df.empty or "account_nm" not in sub_df.columns:
        return {}

    def find_amt(names: tuple[str, ...]) -> float | None:
        for nm in names:
            rows = sub_df[sub_df["account_nm"].astype(str).str.strip() == nm]
            if not rows.empty:
                return safe_float(rows.iloc[0].get("thstrm_amount"))
        return None

    return {
        "operating_income": find_amt(("영업이익", "영업이익(손실)")),
        "net_income": find_amt(("당기순이익", "당기순이익(손실)")),
        "capital_stock": find_amt(("자본금",)),
        "equity": find_amt(("자본총계",)),
        "liabilities": find_amt(("부채총계",)),
        "assets": find_amt(("자산총계",)),
    }


def fetch_kr_finstate_batch(
    dart: OpenDartReader,
    stock_codes: list[str],
    years: tuple[int, ...] = DART_FISCAL_YEARS,
) -> list[dict[str, Any]]:
    """Fetch multi-company annual financial statements in 100-company batches."""
    if not stock_codes:
        return []
    corp_df = dart.corp_codes
    valid = corp_df[corp_df["stock_code"].fillna("").str.strip() != ""].copy()
    valid["stock_code"] = valid["stock_code"].astype(str).str.strip().str.zfill(6)
    stock_to_corp = dict(zip(valid["stock_code"], valid["corp_code"]))
    corp_to_stock = {v: k for k, v in stock_to_corp.items() if k in set(stock_codes)}

    corp_list = list(corp_to_stock.keys())
    rows_out: list[dict[str, Any]] = []

    chunk_size = 100
    for yr in years:
        for i in range(0, len(corp_list), chunk_size):
            batch_corps = corp_list[i : i + chunk_size]
            time.sleep(0.2)
            try:
                df = dart.finstate(",".join(batch_corps), yr, reprt_code="11011")
            except Exception as exc:
                print(f"[KR] batch finstate warn year={yr} idx={i}: {exc}")
                continue
            if df is None or df.empty or "corp_code" not in df.columns:
                continue

            for corp_code, grp in df.groupby("corp_code"):
                ticker = corp_to_stock.get(str(corp_code))
                if not ticker:
                    continue
                cfs_df = grp[grp["fs_div"] == "CFS"] if "fs_div" in grp.columns else pd.DataFrame()
                ofs_df = grp[grp["fs_div"] == "OFS"] if "fs_div" in grp.columns else pd.DataFrame()
                primary = _parse_single_fs_accounts(cfs_df if not cfs_df.empty else ofs_df)
                if not primary:
                    primary = _parse_single_fs_accounts(grp)
                if primary.get("capital_stock") is None and not ofs_df.empty:
                    ofs_parsed = _parse_single_fs_accounts(ofs_df)
                    if ofs_parsed.get("capital_stock") is not None:
                        primary["capital_stock"] = ofs_parsed["capital_stock"]
                if primary:
                    rows_out.append({
                        "market": "KOSDAQ",
                        "ticker": ticker,
                        "fiscal_year": yr,
                        **primary,
                    })
    return rows_out


def _compute_missing_ranges(
    bounds: tuple[str, str] | None,
    start_date: str,
    target_end: str,
) -> list[tuple[str, str]]:
    if bounds is None:
        return [(start_date, target_end)]
    min_d, max_d = bounds
    ranges: list[tuple[str, str]] = []
    if (pd.Timestamp(min_d) - pd.Timestamp(start_date)).days > 4:
        prev_day = (pd.Timestamp(min_d) - pd.Timedelta(days=1)).strftime("%Y-%m-%d")
        if start_date <= prev_day:
            ranges.append((start_date, prev_day))
    if max_d < target_end:
        next_day = (pd.Timestamp(max_d) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
        if next_day <= target_end:
            ranges.append((next_day, target_end))
    return ranges


def _fetch_ohlcv_ranges(ticker: str, ranges: list[tuple[str, str]]) -> tuple[str, pd.DataFrame]:
    frames = []
    for s_dt, e_dt in ranges:
        try:
            df = fdr.DataReader(ticker, s_dt, e_dt)
            if df is not None and not df.empty:
                frames.append(df)
        except Exception:
            pass
    if not frames:
        return ticker, pd.DataFrame()
    return ticker, pd.concat(frames).sort_index()


def run_stage1_kr(
    conn: sqlite3.Connection,
    start_date: str,
    end_date: str | None = None,
    limit: int | None = None,
    max_workers: int = 8,
) -> int:
    """Stage 1: increment KOSDAQ universe, batch financials, and parallel OHLCV in SQLite."""
    if not OPENDART_API_KEY:
        raise RuntimeError("OPENDART_API_KEY is missing in .env")

    universe = load_kosdaq_universe(limit=limit)
    upsert_stocks(conn, universe)

    # Incremental batch financials for tickers without any stored years
    existing_fin = load_financials_by_market(conn, "KOSDAQ")
    missing_fin_codes = [u["ticker"] for u in universe if not existing_fin.get(u["ticker"])]
    if missing_fin_codes:
        print(f"[KR] Fetching batch financials for {len(missing_fin_codes)} stocks...")
        dart = OpenDartReader(OPENDART_API_KEY)
        fin_rows = fetch_kr_finstate_batch(dart, missing_fin_codes)
        upsert_financials(conn, fin_rows)

    # Incremental parallel OHLCV
    target_end = end_date or datetime.now().strftime("%Y-%m-%d")
    bounds_map = get_all_ohlcv_bounds(conn, "KOSDAQ")
    tasks: list[tuple[str, list[tuple[str, str]]]] = []
    for u in universe:
        t = u["ticker"]
        ranges = _compute_missing_ranges(bounds_map.get(t), start_date, target_end)
        if ranges:
            tasks.append((t, ranges))

    print(f"[KR] Parallel OHLCV fetch for {len(tasks)}/{len(universe)} stocks (workers={max_workers})...")
    completed = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = [pool.submit(_fetch_ohlcv_ranges, t, r) for t, r in tasks]
        for fut in as_completed(futures):
            ticker, df = fut.result()
            if not df.empty:
                upsert_ohlcv(conn, "KOSDAQ", ticker, df)
            completed += 1
            if completed % 200 == 0 or completed == len(tasks):
                print(f"[KR] OHLCV progress: {completed}/{len(tasks)}")

    records = build_market_records_from_db(conn, "KOSDAQ", start_date, end_date)
    return len(records)


def _fetch_kr_base_shares(dart: OpenDartReader, code: str) -> float | None:
    for yr in (2023, 2024):
        time.sleep(0.2)
        try:
            df = dart.report(code, "주식총수", yr)
        except Exception:
            continue
        if df is None or df.empty or "se" not in df.columns:
            continue
        rows = df[df["se"].astype(str).str.contains("보통주", na=False)]
        if rows.empty:
            rows = df[df["se"].astype(str).str.contains("합계", na=False)]
        if not rows.empty:
            val = safe_float(rows.iloc[0].get("istc_totqy"))
            if val and val > 0:
                return val
    return None


def run_stage2_kr(
    conn: sqlite3.Connection,
    start_date: str,
    end_date: str | None = None,
    top_n: int = STAGE2_TOP_N,
) -> int:
    """Stage 2: enrich top_n KOSDAQ stocks with DART disclosures and 2y share dilution."""
    if not OPENDART_API_KEY:
        raise RuntimeError("OPENDART_API_KEY is missing in .env")

    records = build_market_records_from_db(conn, "KOSDAQ", start_date, end_date)
    prelim = score_market(records)[:top_n]
    existing_gov = load_governance_by_market(conn, "KOSDAQ", start_date)
    pending = [r for r in prelim if r["ticker"] not in existing_gov]

    if not pending:
        print(f"[KR] Stage 2 already cached in DB for all {len(prelim)} candidates")
        return len(prelim)

    print(f"[KR] Stage 2 enriching {len(pending)}/{len(prelim)} candidates...")
    dart = OpenDartReader(OPENDART_API_KEY)
    cutoff_2y = (datetime.now() - timedelta(days=730)).strftime("%Y%m%d")

    for idx, rec in enumerate(pending, start=1):
        code = rec["ticker"]
        time.sleep(0.2)
        counts = {k: 0 for k in KR_GOV_GROUPS}
        total_disclosures = 0
        rev_splits_2y = 0

        try:
            disc_df = dart.list(code, start=start_date, end=end_date)
            if disc_df is not None and not disc_df.empty:
                total_disclosures = int(len(disc_df))
                titles = disc_df["report_nm"].astype(str)
                for group_name, kws in KR_GOV_GROUPS.items():
                    counts[group_name] = sum(
                        int(titles.str.contains(kw, regex=False, na=False).sum()) for kw in kws
                    )
                if "rcept_dt" in disc_df.columns:
                    recent_titles = disc_df.loc[disc_df["rcept_dt"].astype(str) >= cutoff_2y, "report_nm"].astype(str)
                    rev_splits_2y = int(recent_titles.str.contains("주식병합|감자", regex=True, na=False).sum())
        except Exception as exc:
            print(f"[KR] stage2 list warn {code}: {exc}")

        cur_shares = rec.get("stocks_current")
        base_shares = _fetch_kr_base_shares(dart, code) if cur_shares else None
        dilution_2y = (
            round((cur_shares - base_shares) / base_shares, 4)
            if cur_shares and base_shares and base_shares > 0
            else None
        )

        upsert_governance(
            conn,
            {
                "market": "KOSDAQ",
                "ticker": code,
                "start_date": start_date,
                "total_disclosures": total_disclosures,
                **counts,
                "reverse_splits_2y": rev_splits_2y,
                "share_dilution_2y": dilution_2y,
            },
        )
        if idx % 50 == 0 or idx == len(pending):
            print(f"[KR] Stage 2 progress: {idx}/{len(pending)}")

    return len(prelim)
