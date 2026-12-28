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
    exclude_st: bool = Query(True, description="是否排除 ST/退市股"),
    force: bool = Query(False),
    db: AsyncSession = Depends(get_db),
):
    return await auction_monitor_service.get_overview(
        db,
        trade_date=trade_date,
        exclude_st=exclude_st,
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


@router.get("/ticks/{stock_code}", summary="获取个股 09:15-09:25 集合竞价逐笔演进曲线")
async def get_stock_auction_ticks(
    stock_code: str,
    trade_date: Optional[str] = Query(None, description="交易日期 YYYY-MM-DD"),
    force: bool = Query(False),
):
    return await auction_monitor_service.fetch_stock_auction_ticks(
        stock_code,
        trade_date=trade_date,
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


@router.post("/backfill-ticks", summary="回填当日 09:15/09:20/09:25 竞价逐笔三节点至 SQLite（供多日对比）")
async def backfill_auction_ticks(
    trade_date: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
):
    return await auction_monitor_service.backfill_ticks_to_checkpoints(
        db,
        trade_date=trade_date,
    )
