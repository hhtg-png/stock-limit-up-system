"""Multi-source A-share hot rank & market breadth distribution API."""
from typing import Any, Dict, List
import math

from fastapi import APIRouter, Query
from loguru import logger

from app.services.hot_rank_service import hot_rank_service
from app.services.live_market_stats_service import live_market_stats_service
from app.utils.time_utils import today_cn

router = APIRouter()


def build_market_breadth_distribution(quotes: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """Compute full-market up/flat/down counts and 9-bucket change_pct distribution."""
    buckets = [
        {"key": "ge9", "label": "≥+9%", "count": 0, "tone": "up"},
        {"key": "p5_9", "label": "5~9%", "count": 0, "tone": "up"},
        {"key": "p3_5", "label": "3~5%", "count": 0, "tone": "up"},
        {"key": "p0_3", "label": "0~3%", "count": 0, "tone": "up"},
        {"key": "flat", "label": "平盘", "count": 0, "tone": "flat"},
        {"key": "m0_3", "label": "0~-3%", "count": 0, "tone": "down"},
        {"key": "m3_5", "label": "-3~-5%", "count": 0, "tone": "down"},
        {"key": "m5_9", "label": "-5~-9%", "count": 0, "tone": "down"},
        {"key": "le_m9", "label": "≤-9%", "count": 0, "tone": "down"},
    ]

    up_count = 0
    flat_count = 0
    down_count = 0
    total_count = 0

    for q in quotes.values():
        if not isinstance(q, dict):
            continue
        raw = q.get("change_pct")
        try:
            pct = float(raw)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(pct):
            continue

        total_count += 1
        if pct > 0:
            up_count += 1
            if pct >= 9.0:
                buckets[0]["count"] += 1
            elif pct >= 5.0:
                buckets[1]["count"] += 1
            elif pct >= 3.0:
                buckets[2]["count"] += 1
            else:
                buckets[3]["count"] += 1
        elif pct < 0:
            down_count += 1
            if pct <= -9.0:
                buckets[8]["count"] += 1
            elif pct <= -5.0:
                buckets[7]["count"] += 1
            elif pct <= -3.0:
                buckets[6]["count"] += 1
            else:
                buckets[5]["count"] += 1
        else:
            flat_count += 1
            buckets[4]["count"] += 1

    up_ratio = round((up_count / total_count) * 100.0, 1) if total_count > 0 else 0.0
    return {
        "total_count": total_count,
        "up_count": up_count,
        "flat_count": flat_count,
        "down_count": down_count,
        "up_ratio": up_ratio,
        "buckets": buckets,
    }


@router.get("/summary", summary="获取多源A股人气榜汇总与概念热度")
async def get_hot_rank_summary(
    force: bool = Query(False, description="是否跳过缓存强制刷新"),
):
    return await hot_rank_service.get_summary(force=force)


@router.get("/market-breadth", summary="获取全市场涨跌家数与9档涨跌幅分布")
async def get_market_breadth():
    trade_date = today_cn()
    try:
        snapshot = await live_market_stats_service.get_quotes_snapshot(trade_date)
        quotes = snapshot.get("quotes") or {}
        dist = build_market_breadth_distribution(quotes)
        return {
            "available": dist["total_count"] > 0,
            "trade_date": snapshot.get("trade_date") or trade_date.isoformat(),
            **dist,
        }
    except Exception as exc:
        logger.warning("Market breadth snapshot unavailable: {}", exc)
        return {
            "available": False,
            "trade_date": trade_date.isoformat(),
            **build_market_breadth_distribution({}),
        }
