"""Cross-page watchlist CRUD & live quote / auction enrichment API."""
from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import desc, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.data_collectors.tencent_api import tencent_api
from app.database import get_db
from app.models.watchlist import WatchlistItem
from app.services.hot_rank_service import hot_rank_service

router = APIRouter()


class WatchlistUpsertRequest(BaseModel):
    stock_code: str = Field(..., min_length=6, max_length=12)
    stock_name: str = Field(default="", max_length=80)
    group_name: str = Field(default="明日核心", max_length=40)
    note: str = Field(default="", max_length=500)
    source_page: str = Field(default="", max_length=40)


def _normalize_code(raw: str) -> str:
    digits = "".join(ch for ch in str(raw or "").strip() if ch.isdigit())
    return digits if len(digits) == 6 else str(raw or "").strip()


def _serialize(row: WatchlistItem) -> Dict[str, Any]:
    return {
        "id": row.id,
        "stock_code": row.stock_code,
        "stock_name": row.stock_name or "",
        "group_name": row.group_name or "明日核心",
        "note": row.note or "",
        "source_page": row.source_page or "",
        "created_at": row.created_at.isoformat() if row.created_at else None,
        "updated_at": row.updated_at.isoformat() if row.updated_at else None,
    }


@router.get("", summary="获取自选观察池列表")
async def list_watchlist(
    group_name: Optional[str] = Query(None, description="按分组筛选"),
    db: AsyncSession = Depends(get_db),
):
    stmt = select(WatchlistItem)
    if group_name and group_name.strip():
        stmt = stmt.where(WatchlistItem.group_name == group_name.strip())
    rows = (await db.execute(stmt.order_by(desc(WatchlistItem.created_at), desc(WatchlistItem.id)))).scalars().all()
    return {"items": [_serialize(r) for r in rows]}


@router.get("/quotes", summary="获取自选观察池实时行情、竞价与人气热榜联动数据")
async def list_watchlist_with_quotes(
    group_name: Optional[str] = Query(None, description="按分组筛选"),
    db: AsyncSession = Depends(get_db),
):
    stmt = select(WatchlistItem)
    if group_name and group_name.strip():
        stmt = stmt.where(WatchlistItem.group_name == group_name.strip())
    rows = (await db.execute(stmt.order_by(desc(WatchlistItem.created_at), desc(WatchlistItem.id)))).scalars().all()

    items = [_serialize(r) for r in rows]
    codes = [item["stock_code"] for item in items if len(item["stock_code"]) == 6]

    quotes: Dict[str, Dict[str, Any]] = {}
    if codes:
        try:
            quotes = await tencent_api.get_quotes_batch(codes)
        except Exception:
            quotes = {}

    hot_map: Dict[str, Dict[str, Any]] = {}
    try:
        hot_summary = await hot_rank_service.get_summary(force=False)
        for s in hot_summary.get("stocks") or []:
            hot_map[s["code"]] = {
                "hot_rank": s.get("rank"),
                "heat_score": s.get("heat_score"),
                "board_count": s.get("board_count"),
            }
    except Exception:
        hot_map = {}

    enriched: List[Dict[str, Any]] = []
    for item in items:
        code = item["stock_code"]
        q = quotes.get(code) or {}
        price = q.get("price")
        pre_close = q.get("pre_close")
        open_price = q.get("open")
        open_change_pct = None
        if open_price and pre_close and pre_close > 0:
            open_change_pct = round(((open_price - pre_close) / pre_close) * 100.0, 2)

        hot_info = hot_map.get(code) or {}
        enriched.append(
            {
                **item,
                "stock_name": item["stock_name"] or q.get("name") or code,
                "price": price,
                "change_pct": q.get("change_pct"),
                "open_change_pct": open_change_pct,
                "turnover_rate": q.get("turnover_rate"),
                "amount_wan": q.get("amount"),
                "circulating_value_yi": q.get("circulating_value"),
                "hot_rank": hot_info.get("hot_rank"),
                "heat_score": hot_info.get("heat_score"),
                "board_count": hot_info.get("board_count"),
            }
        )

    return {"items": enriched}


@router.post("", summary="添加或更新自选观察股")
async def upsert_watchlist_item(
    payload: WatchlistUpsertRequest,
    db: AsyncSession = Depends(get_db),
):
    code = _normalize_code(payload.stock_code)
    if len(code) != 6 or not code.isdigit():
        raise HTTPException(status_code=400, detail="Invalid 6-digit stock code")

    stmt = select(WatchlistItem).where(WatchlistItem.stock_code == code)
    existing = (await db.execute(stmt)).scalar_one_or_none()
    now = datetime.now()

    if existing is None:
        row = WatchlistItem(
            stock_code=code,
            stock_name=payload.stock_name.strip(),
            group_name=payload.group_name.strip() or "明日核心",
            note=payload.note.strip(),
            source_page=payload.source_page.strip(),
            created_at=now,
            updated_at=now,
        )
        db.add(row)
        action = "created"
    else:
        if payload.stock_name.strip():
            existing.stock_name = payload.stock_name.strip()
        if payload.group_name.strip():
            existing.group_name = payload.group_name.strip()
        existing.note = payload.note.strip()
        if payload.source_page.strip():
            existing.source_page = payload.source_page.strip()
        existing.updated_at = now
        row = existing
        action = "updated"

    await db.commit()
    await db.refresh(row)
    return {"action": action, "item": _serialize(row)}


@router.delete("/{stock_code}", summary="移除自选观察股")
async def delete_watchlist_item(
    stock_code: str,
    db: AsyncSession = Depends(get_db),
):
    code = _normalize_code(stock_code)
    stmt = select(WatchlistItem).where(WatchlistItem.stock_code == code)
    existing = (await db.execute(stmt)).scalar_one_or_none()
    if existing is None:
        raise HTTPException(status_code=404, detail="Watchlist item not found")
    await db.delete(existing)
    await db.commit()
    return {"deleted": True, "stock_code": code}
