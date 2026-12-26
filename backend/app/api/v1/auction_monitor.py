"""Call-Auction Monitor API: 4-zone Red/Green overview, 10 ranking tabs, and 09:15/09:20/09:25 capture."""
from typing import Optional

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.services.auction_monitor_service import auction_monitor_service

router = APIRouter()


@router.get("/overview", summary="获取集合竞价四区总览（短线风向标 + 近3日红区 + 当日绿区跌停）")
async def get_auction_overview(
    trade_date: Optional[str] = Query(None, description="交易日期 YYYY-MM-DD，省略取最新"),
    force: bool = Query(False),
    db: AsyncSession = Depends(get_db),
):
    return await auction_monitor_service.get_overview(
        db,
        trade_date=trade_date,
        force=force,
    )


@router.get("/ranking", summary="获取集合竞价右侧 10 维排行榜")
async def get_auction_ranking(
    tab: str = Query(
        "limit_up_bid",
        description="limit_up_bid/yesterday_limit_up/volume_surge/grab/dump_cancel/yesterday_broken/yesterday_failed/yesterday_lhb/auction_limit_up/auction_limit_down",
    ),
    trade_date: Optional[str] = Query(None, description="交易日期 YYYY-MM-DD"),
    market: str = Query("a_share", description="a_share / sh_sz_main / gem / star"),
    exclude_st: bool = Query(True),
    force: bool = Query(False),
    db: AsyncSession = Depends(get_db),
):
    return await auction_monitor_service.get_ranking(
        db,
        tab=tab,
        trade_date=trade_date,
        market=market,
        exclude_st=exclude_st,
        force=force,
    )


@router.post("/capture", summary="手动采样并归档指定竞价节点（0915/0920/0925）")
async def capture_auction_checkpoint(
    checkpoint: str = Query("0925", description="0915 / 0920 / 0925"),
    trade_date: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
):
    if checkpoint not in ("0915", "0920", "0925"):
        checkpoint = "0925"
    return await auction_monitor_service.capture_checkpoint(
        db,
        checkpoint=checkpoint,
        trade_date=trade_date,
    )
