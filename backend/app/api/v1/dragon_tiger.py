"""HiThink official Dragon-Tiger List, Limit-Up Statistics, and Auction Opportunities API."""
from typing import Optional

from fastapi import APIRouter, HTTPException, Query

from app.services.hithink_finance_service import HiThinkFinanceError, hithink_finance_service

router = APIRouter()


def _raise_http(exc: HiThinkFinanceError) -> None:
    raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@router.get("/status", summary="检查同花顺官方金融数据接入状态")
async def get_hithink_status():
    return {
        "configured": hithink_finance_service.is_configured(),
        "provider": "Hithink Financial-API",
    }


@router.get("/list", summary="获取同花顺官方龙虎榜（全部/机构/游资）")
async def get_dragon_tiger_list(
    board_type: str = Query("all", description="all 全部 / org 机构榜 / hot_money 游资榜"),
    trade_date: Optional[str] = Query(None, description="交易日期 YYYY-MM-DD，省略返回最近交易日"),
    force: bool = Query(False, description="是否跳过缓存强制刷新"),
):
    try:
        return await hithink_finance_service.get_dragon_tiger_list(
            board_type=board_type,
            trade_date=trade_date,
            force=force,
        )
    except HiThinkFinanceError as exc:
        _raise_http(exc)


@router.get("/stock/{stock_code}", summary="获取个股龙虎榜机构与买卖营业部详情")
async def get_stock_dragon_tiger_detail(
    stock_code: str,
    trade_date: Optional[str] = Query(None, description="交易日期 YYYY-MM-DD"),
    range_days: Optional[int] = Query(None, description="上榜区间 1 或 3"),
    force: bool = Query(False),
):
    try:
        return await hithink_finance_service.get_stock_institution_detail(
            stock_code,
            trade_date=trade_date,
            range_days=range_days,
            force=force,
        )
    except HiThinkFinanceError as exc:
        _raise_http(exc)


@router.get("/limit-stats", summary="获取同花顺官方涨停强度与连板晋级率统计")
async def get_official_limit_up_stats(
    trade_date: Optional[str] = Query(None, description="交易日期 YYYY-MM-DD"),
    force: bool = Query(False),
):
    try:
        return await hithink_finance_service.get_limit_up_statistics(
            trade_date=trade_date,
            force=force,
        )
    except HiThinkFinanceError as exc:
        _raise_http(exc)


@router.get("/auction-opportunities", summary="获取同花顺官方集合竞价个股机会筛选")
async def get_auction_opportunities(
    trade_date: Optional[str] = Query(None, description="交易日期 YYYY-MM-DD"),
    market: str = Query("a_share", description="a_share / sh_sz_main / gem / star"),
    exclude_st: bool = Query(True, description="是否排除 ST"),
    warn_types: Optional[str] = Query(None, description="逗号分隔异动类型码"),
    page: int = Query(1, ge=1),
    size: int = Query(20, ge=1, le=20),
    force: bool = Query(False),
):
    try:
        return await hithink_finance_service.get_auction_opportunities(
            trade_date=trade_date,
            market=market,
            exclude_st=exclude_st,
            warn_types=warn_types,
            page=page,
            size=size,
            force=force,
        )
    except HiThinkFinanceError as exc:
        _raise_http(exc)
