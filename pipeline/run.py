"""CLI entrypoint for KOSDAQ vs NASDAQ Junk Stock Tracker SQLite pipeline."""

import argparse
import json
from datetime import datetime
from pathlib import Path
from typing import Any

from pipeline.config import DEFAULT_WEIGHTS, OUTPUT_DIR, STAGE2_TOP_N, START_DATE
from pipeline.db import (
    build_market_records_from_db,
    init_db,
    upsert_score_snapshots,
)
from pipeline.export_hugo import export_hugo_data
from pipeline.fetch_kr import run_stage1_kr, run_stage2_kr
from pipeline.fetch_us import run_stage1_us, run_stage2_us
from pipeline.scorer import build_pooled_top20, score_market


def _write_ranking(path: Path, market: str, start_date: str, end_date: str | None, ranked: list[dict[str, Any]]) -> None:
    payload = {
        "updated_at": datetime.now().strftime("%Y-%m-%d"),
        "start_date": start_date,
        "end_date": end_date,
        "market": market,
        "count": len(ranked),
        "default_weights": DEFAULT_WEIGHTS,
        "stocks": ranked,
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run KOSDAQ vs NASDAQ junk stock SQLite pipeline.")
    parser.add_argument("--market", choices=("kr", "us", "all"), default="all")
    parser.add_argument("--stage", choices=("1", "2", "score", "all"), default="all")
    parser.add_argument("--start-date", default=START_DATE)
    parser.add_argument("--end-date", default=None)
    parser.add_argument("--top-n", type=int, default=STAGE2_TOP_N)
    parser.add_argument("--limit", type=int, default=None, help="Limit universe size for smoke testing.")
    parser.add_argument("--workers", type=int, default=8, help="Parallel workers for KOSDAQ OHLCV.")
    args = parser.parse_args()

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    conn = init_db()
    run_kr = args.market in ("kr", "all")
    run_us = args.market in ("us", "all")
    run_date = args.end_date or datetime.now().strftime("%Y-%m-%d")

    try:
        if args.stage in ("1", "all"):
            if run_kr:
                kr_cnt = run_stage1_kr(
                    conn,
                    start_date=args.start_date,
                    end_date=args.end_date,
                    limit=args.limit,
                    max_workers=args.workers,
                )
                print(f"[KR] Stage 1 active stocks in DB: {kr_cnt}")
            if run_us:
                us_cnt = run_stage1_us(
                    conn,
                    start_date=args.start_date,
                    end_date=args.end_date,
                    limit=args.limit,
                )
                print(f"[US] Stage 1 active stocks in DB: {us_cnt}")

        if args.stage in ("2", "all"):
            if run_kr:
                kr_s2 = run_stage2_kr(conn, start_date=args.start_date, end_date=args.end_date, top_n=args.top_n)
                print(f"[KR] Stage 2 candidates ready: {kr_s2}")
            if run_us:
                us_s2 = run_stage2_us(conn, start_date=args.start_date, end_date=args.end_date, top_n=args.top_n)
                print(f"[US] Stage 2 candidates ready: {us_s2}")

        if args.stage in ("score", "all"):
            kr_ranked: list[dict[str, Any]] = []
            us_ranked: list[dict[str, Any]] = []

            if run_kr:
                kr_records = build_market_records_from_db(conn, "KOSDAQ", args.start_date, args.end_date)
                kr_ranked = score_market(kr_records)
                upsert_score_snapshots(conn, run_date, kr_ranked)
                _write_ranking(
                    OUTPUT_DIR / "ranking_kosdaq.json",
                    "KOSDAQ",
                    args.start_date,
                    args.end_date,
                    kr_ranked,
                )
                print(f"[KR] Ranked {len(kr_ranked)} stocks -> output/ranking_kosdaq.json")

            if run_us:
                us_records = build_market_records_from_db(conn, "NASDAQ", args.start_date, args.end_date)
                us_ranked = score_market(us_records)
                upsert_score_snapshots(conn, run_date, us_ranked)
                _write_ranking(
                    OUTPUT_DIR / "ranking_nasdaq.json",
                    "NASDAQ",
                    args.start_date,
                    args.end_date,
                    us_ranked,
                )
                print(f"[US] Ranked {len(us_ranked)} stocks -> output/ranking_nasdaq.json")

            if kr_ranked and us_ranked:
                pooled = build_pooled_top20(kr_ranked, us_ranked, top_k=10)
                pooled["updated_at"] = run_date
                pooled["start_date"] = args.start_date
                pooled["end_date"] = args.end_date
                (OUTPUT_DIR / "pooled_top20.json").write_text(
                    json.dumps(pooled, ensure_ascii=False, indent=2), encoding="utf-8"
                )
                print(f"[POOL] Built {pooled['count']}-stock comparison -> output/pooled_top20.json")
            hugo_counts = export_hugo_data()
            print(f"[HUGO] Exported compact data -> hugo-site/data/ ({hugo_counts})")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
