"""Shared metric calculators, 3D Junk Score normalization, and 20-stock pooling."""

import math
from typing import Any

import pandas as pd

from pipeline.config import DEFAULT_WEIGHTS


def safe_float(val: Any) -> float | None:
    """Convert raw numeric or comma-formatted string to finite float or None."""
    if val is None or pd.isna(val):
        return None
    if isinstance(val, str):
        cleaned = val.replace(",", "").strip()
        if not cleaned or cleaned == "-":
            return None
        val = cleaned
    try:
        num = float(val)
        return None if math.isnan(num) or math.isinf(num) else num
    except (TypeError, ValueError):
        return None


def compute_price_metrics(
    df: pd.DataFrame,
    penny_threshold: float,
    splits: pd.Series | None = None,
) -> dict[str, Any]:
    """Compute common price volatility and anomaly metrics from OHLCV DataFrame."""
    if df is None or df.empty or "Close" not in df.columns or "Volume" not in df.columns:
        return {"ohlcv_days": 0}

    clean = df[df["Close"].notna() & (df["Close"] > 0)].sort_index()
    if clean.empty:
        return {"ohlcv_days": 0}

    close = clean["Close"].astype(float)
    volume = clean["Volume"].fillna(0).astype(float)
    ret = close.pct_change().dropna()
    amount = close * volume

    latest_close = float(close.iloc[-1])
    latest_date = str(clean.index[-1])[:10]
    vol_20d = float(ret.tail(20).std() * math.sqrt(252)) if len(ret) >= 20 else None

    recent_60_ret = ret.tail(60)
    spike_15pct_60d = int((recent_60_ret.abs() >= 0.15).sum()) if not recent_60_ret.empty else None

    intraday_range_60d = None
    if {"High", "Low"}.issubset(clean.columns):
        recent_60 = clean.tail(60)
        hl_pct = (recent_60["High"] - recent_60["Low"]) / recent_60["Close"]
        intraday_range_60d = safe_float(hl_pct.mean())

    avg_amt_20 = safe_float(amount.tail(20).mean()) if len(amount) >= 20 else None
    avg_amt_250 = safe_float(amount.tail(250).mean()) if len(amount) >= 60 else None
    turnover_ratio = (
        round(avg_amt_20 / avg_amt_250, 3)
        if avg_amt_20 is not None and avg_amt_250 is not None and avg_amt_250 > 0
        else None
    )
    spike_5x_days_250d = (
        int((amount.tail(250) >= avg_amt_250 * 5).sum())
        if avg_amt_250 is not None and avg_amt_250 > 0
        else None
    )

    reverse_splits_2y = None
    if splits is not None:
        if not splits.empty:
            cutoff = pd.Timestamp.now(tz=splits.index.tz) - pd.Timedelta(days=730)
            recent_splits = splits[(splits.index >= cutoff) & (splits > 0) & (splits < 1.0)]
            reverse_splits_2y = int(len(recent_splits))
        else:
            reverse_splits_2y = 0

    return {
        "ohlcv_days": int(len(clean)),
        "latest_date": latest_date,
        "latest_close": round(latest_close, 4),
        "latest_volume": int(volume.iloc[-1]),
        "ann_vol_20d": round(vol_20d, 4) if vol_20d is not None else None,
        "abs_ret_15pct_60d": spike_15pct_60d,
        "avg_intraday_range_60d": round(intraday_range_60d, 4) if intraday_range_60d is not None else None,
        "amt_ratio_20d_250d": turnover_ratio,
        "amt_spike_5x_250d": spike_5x_days_250d,
        "is_penny": bool(latest_close < penny_threshold),
        "reverse_splits_2y": reverse_splits_2y,
    }


def count_consecutive_losses(yearly_values: list[tuple[int, float | None]]) -> int | None:
    """Count trailing consecutive years with negative values."""
    valid = [(y, v) for y, v in sorted(yearly_values, key=lambda x: x[0]) if v is not None]
    if not valid:
        return None
    streak = 0
    for _, val in reversed(valid):
        if val < 0:
            streak += 1
        else:
            break
    return streak


def winsorize_series(series: pd.Series, lower: float = 0.01, upper: float = 0.99) -> pd.Series:
    """Clip non-null numeric series to [lower, upper] quantiles."""
    valid = series.dropna()
    if len(valid) < 5:
        return series
    lo = valid.quantile(lower)
    hi = valid.quantile(upper)
    return series.clip(lower=lo, upper=hi)


def percentile_rank_series(series: pd.Series) -> pd.Series:
    """Winsorize then map values to 0..100 percentile rank; constant series maps to 0.0."""
    valid = series.dropna()
    if valid.empty:
        return pd.Series(float("nan"), index=series.index)
    if valid.nunique() <= 1:
        # All equal (e.g., all zeros): assign 0 if value <= 0 else 50
        fill_val = 0.0 if float(valid.iloc[0]) <= 0 else 50.0
        return series.apply(lambda x: fill_val if pd.notna(x) else float("nan"))
    clipped = winsorize_series(series)
    return clipped.rank(pct=True, method="average") * 100.0


def minmax_scale_series(series: pd.Series) -> pd.Series:
    """Scale non-null values to 0..100 via Min-Max; constant series maps to 0.0 or 50.0."""
    valid = series.dropna()
    if valid.empty:
        return pd.Series(float("nan"), index=series.index)
    lo = float(valid.min())
    hi = float(valid.max())
    if hi <= lo:
        fill_val = 0.0 if lo <= 0 else 50.0
        return series.apply(lambda x: fill_val if pd.notna(x) else float("nan"))
    return ((series - lo) / (hi - lo)) * 100.0


def _weighted_mean_with_coverage(
    sub_scores: dict[str, pd.Series],
    sub_weights: dict[str, float],
    index: pd.Index,
) -> tuple[pd.Series, pd.Series]:
    """Combine sub-scores ignoring NaNs by re-normalizing available weights."""
    total_weight = sum(sub_weights.values())
    scores_out = []
    cov_out = []
    for idx in index:
        w_sum = 0.0
        val_sum = 0.0
        for key, weight in sub_weights.items():
            val = sub_scores[key].loc[idx]
            if pd.notna(val):
                w_sum += weight
                val_sum += float(val) * weight
        if w_sum > 0:
            scores_out.append(round(val_sum / w_sum, 2))
            cov_out.append(round(w_sum / total_weight, 4))
        else:
            scores_out.append(0.0)
            cov_out.append(0.0)
    return pd.Series(scores_out, index=index), pd.Series(cov_out, index=index)


def _extract_feature_frame(records: list[dict[str, Any]]) -> pd.DataFrame:
    rows = []
    for r in records:
        p = r.get("price") or {}
        f = r.get("financial") or {}
        g = r.get("governance") or {}

        is_penny = p.get("is_penny")
        rs_2y = p.get("reverse_splits_2y")
        penny_rsplit = None
        if is_penny is not None:
            penny_rsplit = (60.0 if is_penny else 0.0) + (40.0 if (rs_2y or 0) >= 1 else 0.0)

        op_loss = f.get("consec_op_loss_years")
        net_loss = f.get("consec_net_loss_years")
        neg_eq = f.get("negative_equity")
        imp_pct = f.get("capital_impairment_pct")
        equity_distress = None
        if neg_eq is True:
            equity_distress = 100.0
        elif imp_pct is not None:
            equity_distress = max(0.0, min(50.0, float(imp_pct))) * 2.0
        elif neg_eq is False:
            equity_distress = 0.0

        dilution = f.get("share_dilution_2y")
        dilution_pos = max(0.0, float(dilution)) if dilution is not None else None

        rows.append({
            "ann_vol_20d": p.get("ann_vol_20d"),
            "abs_ret_15pct_60d": p.get("abs_ret_15pct_60d"),
            "avg_intraday_range_60d": p.get("avg_intraday_range_60d"),
            "amt_spike_5x_250d": p.get("amt_spike_5x_250d"),
            "penny_and_rsplit": penny_rsplit,
            "consec_op_loss_score": min(4, int(op_loss)) * 25.0 if op_loss is not None else None,
            "consec_net_loss_score": min(4, int(net_loss)) * 25.0 if net_loss is not None else None,
            "equity_distress": equity_distress,
            "debt_ratio": f.get("debt_ratio"),
            "share_dilution_pos": dilution_pos,
            "audit_delist_hits": g.get("audit_delist_hits"),
            "mgmt_change_hits": g.get("mgmt_change_hits"),
            "mezzanine_dilution_hits": g.get("mezzanine_dilution_hits"),
            "name_purpose_hits": g.get("name_purpose_hits"),
        })
    return pd.DataFrame(rows)


PRICE_WEIGHTS = {
    "ann_vol_20d": 0.30,
    "abs_ret_15pct_60d": 0.20,
    "avg_intraday_range_60d": 0.15,
    "amt_spike_5x_250d": 0.15,
    "penny_and_rsplit": 0.20,
}

FINANCIAL_WEIGHTS = {
    "consec_op_loss_score": 0.30,
    "consec_net_loss_score": 0.15,
    "equity_distress": 0.25,
    "debt_ratio": 0.15,
    "share_dilution_pos": 0.15,
}

GOVERNANCE_WEIGHTS = {
    "audit_delist_hits": 0.45,
    "mgmt_change_hits": 0.25,
    "mezzanine_dilution_hits": 0.20,
    "name_purpose_hits": 0.10,
}


def _score_frame(df: pd.DataFrame, scaler_fn) -> tuple[pd.DataFrame, pd.Series]:
    price_subs = {
        "ann_vol_20d": scaler_fn(df["ann_vol_20d"]),
        "abs_ret_15pct_60d": scaler_fn(df["abs_ret_15pct_60d"]),
        "avg_intraday_range_60d": scaler_fn(df["avg_intraday_range_60d"]),
        "amt_spike_5x_250d": scaler_fn(df["amt_spike_5x_250d"]),
        "penny_and_rsplit": df["penny_and_rsplit"],
    }
    fin_subs = {
        "consec_op_loss_score": df["consec_op_loss_score"],
        "consec_net_loss_score": df["consec_net_loss_score"],
        "equity_distress": df["equity_distress"],
        "debt_ratio": scaler_fn(df["debt_ratio"]),
        "share_dilution_pos": scaler_fn(df["share_dilution_pos"]),
    }
    gov_subs = {
        "audit_delist_hits": scaler_fn(df["audit_delist_hits"]),
        "mgmt_change_hits": scaler_fn(df["mgmt_change_hits"]),
        "mezzanine_dilution_hits": scaler_fn(df["mezzanine_dilution_hits"]),
        "name_purpose_hits": scaler_fn(df["name_purpose_hits"]),
    }

    d_price, cov_p = _weighted_mean_with_coverage(price_subs, PRICE_WEIGHTS, df.index)
    d_fin, cov_f = _weighted_mean_with_coverage(fin_subs, FINANCIAL_WEIGHTS, df.index)
    d_gov, cov_g = _weighted_mean_with_coverage(gov_subs, GOVERNANCE_WEIGHTS, df.index)

    has_gov = df[list(GOVERNANCE_WEIGHTS)].notna().any(axis=1)
    coverage = pd.Series(
        [
            round(
                (cov_p.loc[i] * 0.4 + cov_f.loc[i] * 0.4 + (cov_g.loc[i] * 0.2 if has_gov.loc[i] else 0.0)),
                4,
            )
            for i in df.index
        ],
        index=df.index,
    )
    out = pd.DataFrame(
        {"d_price": d_price, "d_financial": d_fin, "d_governance": d_gov},
        index=df.index,
    )
    return out, coverage


def score_market(
    records: list[dict[str, Any]],
    weights: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Score stocks within a single market using pure 3D factors (no size adjustment)."""
    if not records:
        return []
    w = weights or DEFAULT_WEIGHTS
    df = _extract_feature_frame(records)
    dim_df, coverage = _score_frame(df, percentile_rank_series)

    scored: list[dict[str, Any]] = []
    for idx, rec in enumerate(records):
        dp = float(dim_df.loc[idx, "d_price"])
        dfin = float(dim_df.loc[idx, "d_financial"])
        dgov = float(dim_df.loc[idx, "d_governance"])
        # During Stage 1 (no governance data yet), re-normalize price + financial weights
        has_gov = bool(df.loc[idx, list(GOVERNANCE_WEIGHTS)].notna().any())
        if has_gov:
            total = dp * w["price"] + dfin * w["financial"] + dgov * w["governance"]
        else:
            pf_sum = w["price"] + w["financial"]
            total = (dp * w["price"] + dfin * w["financial"]) / pf_sum if pf_sum > 0 else 0.0

        enriched = dict(rec)
        enriched["d_price"] = round(dp, 2)
        enriched["d_financial"] = round(dfin, 2)
        enriched["d_governance"] = round(dgov, 2)
        enriched["total_score"] = round(total, 2)
        enriched["data_coverage"] = float(coverage.loc[idx])
        scored.append(enriched)

    scored.sort(key=lambda x: x["total_score"], reverse=True)
    for rank, item in enumerate(scored, start=1):
        item["market_rank"] = rank
    return scored


def build_pooled_top20(
    kr_ranked: list[dict[str, Any]],
    us_ranked: list[dict[str, Any]],
    top_k: int = 10,
    weights: dict[str, float] | None = None,
) -> dict[str, Any]:
    """Pool top_k from each market and compute 0..100 Min-Max 3D coordinates and pooled rank."""
    w = weights or DEFAULT_WEIGHTS
    pool = list(kr_ranked[:top_k]) + list(us_ranked[:top_k])
    if not pool:
        return {"count": 0, "stocks": []}

    df = _extract_feature_frame(pool)
    dim_df, _ = _score_frame(df, minmax_scale_series)

    pooled_items: list[dict[str, Any]] = []
    for idx, rec in enumerate(pool):
        pp = float(dim_df.loc[idx, "d_price"])
        pf = float(dim_df.loc[idx, "d_financial"])
        pg = float(dim_df.loc[idx, "d_governance"])
        p_total = pp * w["price"] + pf * w["financial"] + pg * w["governance"]

        item = dict(rec)
        item["pooled_price"] = round(pp, 2)
        item["pooled_financial"] = round(pf, 2)
        item["pooled_governance"] = round(pg, 2)
        item["pooled_total"] = round(p_total, 2)
        pooled_items.append(item)

    pooled_items.sort(key=lambda x: x["pooled_total"], reverse=True)
    for rank, item in enumerate(pooled_items, start=1):
        item["pooled_rank"] = rank

    return {
        "count": len(pooled_items),
        "weights": w,
        "stocks": pooled_items,
    }
