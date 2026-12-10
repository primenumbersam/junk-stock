"""Export compact JSON payloads from output/ to hugo-site/data/ for static dashboard."""

import json
from pathlib import Path
from typing import Any

from pipeline.config import OUTPUT_DIR, ROOT_DIR

HUGO_DATA_DIR = ROOT_DIR / "hugo-site" / "data"


def _slim_stock(s: dict[str, Any], include_pooled: bool = False) -> dict[str, Any]:
    p = s.get("price") or {}
    f = s.get("financial") or {}
    g = s.get("governance") or {}
    item: dict[str, Any] = {
        "market": s.get("market"),
        "ticker": s.get("ticker"),
        "name": s.get("name"),
        "market_rank": s.get("market_rank"),
        "d_price": s.get("d_price"),
        "d_financial": s.get("d_financial"),
        "d_governance": s.get("d_governance"),
        "total_score": s.get("total_score"),
        "data_coverage": s.get("data_coverage"),
        "latest_close": p.get("latest_close"),
        "ann_vol_20d": p.get("ann_vol_20d"),
        "abs_ret_15pct_60d": p.get("abs_ret_15pct_60d"),
        "amt_spike_5x_250d": p.get("amt_spike_5x_250d"),
        "is_penny": p.get("is_penny"),
        "reverse_splits_2y": p.get("reverse_splits_2y"),
        "consec_op_loss_years": f.get("consec_op_loss_years"),
        "consec_net_loss_years": f.get("consec_net_loss_years"),
        "negative_equity": f.get("negative_equity"),
        "capital_impairment_pct": f.get("capital_impairment_pct"),
        "debt_ratio": f.get("debt_ratio"),
        "share_dilution_2y": f.get("share_dilution_2y"),
        "audit_delist_hits": g.get("audit_delist_hits"),
        "mgmt_change_hits": g.get("mgmt_change_hits"),
        "mezzanine_dilution_hits": g.get("mezzanine_dilution_hits"),
        "name_purpose_hits": g.get("name_purpose_hits"),
    }
    if include_pooled:
        item.update({
            "pooled_rank": s.get("pooled_rank"),
            "pooled_price": s.get("pooled_price"),
            "pooled_financial": s.get("pooled_financial"),
            "pooled_governance": s.get("pooled_governance"),
            "pooled_total": s.get("pooled_total"),
        })
    return item


def _convert_file(src: Path, dst: Path, include_pooled: bool = False) -> int:
    if not src.exists():
        return 0
    raw = json.loads(src.read_text(encoding="utf-8"))
    slim_stocks = [_slim_stock(s, include_pooled=include_pooled) for s in raw.get("stocks", [])]
    payload = {k: v for k, v in raw.items() if k != "stocks"}
    payload["stocks"] = slim_stocks
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    return len(slim_stocks)


def export_hugo_data() -> dict[str, int]:
    """Generate compact Hugo data JSON files from output/ artifacts."""
    counts = {
        "kosdaq": _convert_file(OUTPUT_DIR / "ranking_kosdaq.json", HUGO_DATA_DIR / "ranking_kosdaq.json"),
        "nasdaq": _convert_file(OUTPUT_DIR / "ranking_nasdaq.json", HUGO_DATA_DIR / "ranking_nasdaq.json"),
        "pooled": _convert_file(OUTPUT_DIR / "pooled_top20.json", HUGO_DATA_DIR / "pooled_top20.json", include_pooled=True),
    }
    return counts


if __name__ == "__main__":
    res = export_hugo_data()
    print(f"[HUGO] Exported data counts: {res}")
