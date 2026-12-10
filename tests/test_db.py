"""Unit tests for SQLite incremental storage and DB record assembly."""

from pathlib import Path
import pandas as pd

from pipeline.db import (
    build_market_records_from_db,
    get_inactive_tickers,
    get_ohlcv_bounds,
    init_db,
    load_ohlcv_df,
    mark_stock_inactive,
    upsert_financials,
    upsert_governance,
    upsert_ohlcv,
    upsert_score_snapshots,
    upsert_stocks,
)


def _sample_ohlcv(start: str, periods: int) -> pd.DataFrame:
    idx = pd.date_range(start, periods=periods, freq="B")
    return pd.DataFrame(
        {
            "Open": [500.0] * periods,
            "High": [550.0] * periods,
            "Low": [480.0] * periods,
            "Close": [510.0 + i for i in range(periods)],
            "Volume": [20000] * periods,
        },
        index=idx,
    )


def test_incremental_ohlcv_backfill_and_tail(tmp_path: Path):
    conn = init_db(tmp_path / "test.db")
    try:
        # Insert 2026 slice first
        df_2026 = _sample_ohlcv("2026-01-05", 70)
        upsert_ohlcv(conn, "KOSDAQ", "123450", df_2026)
        min_d, max_d = get_ohlcv_bounds(conn, "KOSDAQ", "123450")
        assert min_d == "2026-01-05"

        # Backfill 2024 slice
        df_2024 = _sample_ohlcv("2024-01-02", 20)
        upsert_ohlcv(conn, "KOSDAQ", "123450", df_2024)
        min_d2, max_d2 = get_ohlcv_bounds(conn, "KOSDAQ", "123450")
        assert min_d2 == "2024-01-02"
        assert max_d2 == max_d

        # Re-inserting overlapping rows should not duplicate
        upsert_ohlcv(conn, "KOSDAQ", "123450", df_2024)
        loaded_2026 = load_ohlcv_df(conn, "KOSDAQ", "123450", "2026-01-01")
        assert len(loaded_2026) == 70
        loaded_all = load_ohlcv_df(conn, "KOSDAQ", "123450", "2024-01-01")
        assert len(loaded_all) == 90
    finally:
        conn.close()


def test_build_records_and_snapshots(tmp_path: Path):
    conn = init_db(tmp_path / "test.db")
    try:
        upsert_stocks(
            conn,
            [
                {
                    "market": "NASDAQ",
                    "ticker": "JUNK",
                    "name": "Junk Corp",
                    "cik": "0000000001",
                    "is_active": 1,
                }
            ],
        )
        mark_stock_inactive(conn, "NASDAQ", "FORN", "Foreign ADR", "0000000002")
        assert "FORN" in get_inactive_tickers(conn, "NASDAQ")

        upsert_ohlcv(conn, "NASDAQ", "JUNK", _sample_ohlcv("2026-01-05", 70))
        upsert_financials(
            conn,
            [
                {
                    "market": "NASDAQ",
                    "ticker": "JUNK",
                    "fiscal_year": 2024,
                    "operating_income": -100.0,
                    "net_income": -120.0,
                    "equity": -50.0,
                    "liabilities": 300.0,
                    "assets": 250.0,
                    "shares": 1000.0,
                },
                {
                    "market": "NASDAQ",
                    "ticker": "JUNK",
                    "fiscal_year": 2025,
                    "operating_income": -200.0,
                    "net_income": -220.0,
                    "equity": -150.0,
                    "liabilities": 400.0,
                    "assets": 250.0,
                    "shares": 2500.0,
                },
            ],
        )
        upsert_governance(
            conn,
            {
                "market": "NASDAQ",
                "ticker": "JUNK",
                "start_date": "2026-01-01",
                "total_disclosures": 30,
                "audit_delist_hits": 2,
                "mgmt_change_hits": 3,
                "mezzanine_dilution_hits": 4,
                "name_purpose_hits": 1,
                "reverse_splits_2y": 1,
                "share_dilution_2y": 1.5,
            },
        )

        records = build_market_records_from_db(conn, "NASDAQ", "2026-01-01")
        assert len(records) == 1
        rec = records[0]
        assert rec["financial"]["consec_op_loss_years"] == 2
        assert rec["financial"]["negative_equity"] is True
        assert rec["price"]["reverse_splits_2y"] == 1
        assert rec["governance"]["audit_delist_hits"] == 2

        upsert_score_snapshots(
            conn,
            "2026-12-10",
            [
                {
                    "market": "NASDAQ",
                    "ticker": "JUNK",
                    "d_price": 80.0,
                    "d_financial": 90.0,
                    "d_governance": 70.0,
                    "total_score": 82.0,
                    "market_rank": 1,
                    "data_coverage": 1.0,
                }
            ],
        )
        row = conn.execute("SELECT total_score, market_rank FROM score_snapshots WHERE ticker='JUNK'").fetchone()
        assert row["total_score"] == 82.0
        assert row["market_rank"] == 1
    finally:
        conn.close()
