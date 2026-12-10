"""Unit tests for scorer normalization, missing handling, and 20-stock pooling."""

import math
import pandas as pd

from pipeline.scorer import (
    build_pooled_top20,
    compute_price_metrics,
    count_consecutive_losses,
    minmax_scale_series,
    score_market,
    winsorize_series,
)


def _make_stock(
    market: str,
    ticker: str,
    vol: float,
    spike15: int,
    intraday: float,
    amt_spike: int,
    penny: bool,
    rsplit: int,
    op_loss: int,
    net_loss: int,
    neg_eq: bool,
    debt: float,
    dilution: float | None,
    audit: int,
    mgmt: int,
    mezz: int,
    name_chg: int,
    imp_pct: float | None = None,
) -> dict:
    return {
        "market": market,
        "ticker": ticker,
        "name": f"Test-{ticker}",
        "price": {
            "ann_vol_20d": vol,
            "abs_ret_15pct_60d": spike15,
            "avg_intraday_range_60d": intraday,
            "amt_spike_5x_250d": amt_spike,
            "is_penny": penny,
            "reverse_splits_2y": rsplit,
        },
        "financial": {
            "consec_op_loss_years": op_loss,
            "consec_net_loss_years": net_loss,
            "negative_equity": neg_eq,
            "capital_impairment_pct": imp_pct,
            "debt_ratio": debt,
            "share_dilution_2y": dilution,
        },
        "governance": {
            "audit_delist_hits": audit,
            "mgmt_change_hits": mgmt,
            "mezzanine_dilution_hits": mezz,
            "name_purpose_hits": name_chg,
        },
    }


def test_winsorize_clips_extreme_outlier():
    s = pd.Series([1.0, 2.0, 3.0, 4.0, 5.0, 1000.0])
    clipped = winsorize_series(s, lower=0.05, upper=0.90)
    assert clipped.max() < 1000.0
    assert clipped.min() >= 1.0


def test_consecutive_losses_trailing():
    assert count_consecutive_losses([(2022, 100.0), (2023, -10.0), (2024, -5.0), (2025, -1.0)]) == 3
    assert count_consecutive_losses([(2022, -10.0), (2023, 5.0), (2024, -1.0)]) == 1
    assert count_consecutive_losses([(2024, 10.0), (2025, 20.0)]) == 0
    assert count_consecutive_losses([(2024, None)]) is None


def test_missing_feature_renormalization_and_coverage():
    s1 = _make_stock("KOSDAQ", "BLUE", 0.2, 0, 0.02, 0, False, 0, 0, 0, False, 0.2, 0.0, 0, 0, 0, 0)
    s2 = _make_stock("KOSDAQ", "JUNK", 1.5, 5, 0.15, 10, True, 1, 4, 4, True, 2.5, None, 5, 4, 8, 2)
    ranked = score_market([s1, s2])
    assert ranked[0]["ticker"] == "JUNK"
    assert ranked[1]["ticker"] == "BLUE"
    assert ranked[0]["data_coverage"] < 1.0
    assert ranked[1]["data_coverage"] == 1.0
    assert ranked[0]["total_score"] > ranked[1]["total_score"]


def test_pooled_top20_3d_coords_bounded_and_finite():
    kr = [
        _make_stock("KOSDAQ", f"KR{i}", 0.3 + i * 0.1, i, 0.03 + i * 0.01, i, i > 7, 1 if i > 8 else 0,
                    min(4, i // 3), min(4, i // 3), i > 8, 0.3 + i * 0.1, 0.1 * i, i // 2, i, i, i // 3)
        for i in range(12)
    ]
    us = [
        _make_stock("NASDAQ", f"US{i}", 0.25 + i * 0.12, i, 0.02 + i * 0.015, i, i > 7, 1 if i > 7 else 0,
                    min(4, i // 2), min(4, i // 2), i > 8, 0.2 + i * 0.2, 0.15 * i, i // 2, i, i // 2, i // 4)
        for i in range(12)
    ]
    kr_ranked = score_market(kr)
    us_ranked = score_market(us)
    pooled = build_pooled_top20(kr_ranked, us_ranked, top_k=10)
    assert pooled["count"] == 20
    for item in pooled["stocks"]:
        for key in ("pooled_price", "pooled_financial", "pooled_governance", "pooled_total"):
            val = item[key]
            assert not math.isnan(val)
            assert 0.0 <= val <= 100.0
    ranks = [s["pooled_rank"] for s in pooled["stocks"]]
    assert ranks == list(range(1, 21))


def test_minmax_constant_zero_maps_to_zero():
    s = pd.Series([0.0, 0.0, 0.0])
    scaled = minmax_scale_series(s)
    assert (scaled == 0.0).all()


def test_compute_price_metrics_basic():
    idx = pd.date_range("2025-01-01", periods=80, freq="B")
    df = pd.DataFrame(
        {
            "Open": [900.0] * 80,
            "High": [950.0] * 80,
            "Low": [850.0] * 80,
            "Close": [900.0 + (i % 5) * 10 for i in range(80)],
            "Volume": [10000] * 80,
        },
        index=idx,
    )
    metrics = compute_price_metrics(df, penny_threshold=1000.0)
    assert metrics["ohlcv_days"] == 80
    assert metrics["is_penny"] is True
    assert metrics["ann_vol_20d"] is not None
