"""HiThink official Financial-API routes: Dragon-Tiger, Department, Anomalies, Skyrocket, Notices, Flash, Topics."""
from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.models.watchlist import WatchlistItem
from app.services.hithink_finance_service import HiThinkFinanceError, hithink_finance_service

router = APIRouter()


class WatchlistNoticeScanRequest(BaseModel):
    stock_codes: List[str] = Field(default_factory=list, description="最多20个股票代码")
    days: int = Field(3, ge=1, le=14, description="回溯天数")
    force: bool = Field(False, description="是否跳过缓存")


def _raise_http(exc: HiThinkFinanceError) -> None:
    raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@router.get("/status", summary="检查同花顺官方金融数据接入状态与额度缓存统计")
async def get_hithink_status():
    return {
        "configured": hithink_finance_service.is_configured(),
        "provider": "Hithink Financial-API",
        "telemetry": hithink_finance_service.get_telemetry(),
    }


@router.post("/archive/sync", summary="手动归档当日同花顺官方快照至本地数据库")
async def sync_hithink_archive(
    trade_date: Optional[str] = Query(None, description="交易日期 YYYY-MM-DD"),
    force: bool = Query(False, description="是否强制重新拉取"),
):
    return await hithink_finance_service.archive_daily_checkpoints(
        trade_date=trade_date,
        force=force,
    )


@router.get("/signals-map", summary="获取涨停列表与自选池跨模块徽标映射（龙虎榜+竞价）")
async def get_signals_map(
    trade_date: Optional[str] = Query(None, description="交易日期 YYYY-MM-DD"),
):
    return await hithink_finance_service.get_signals_map(trade_date=trade_date)


@router.get("/watchlist-pulse", summary="获取自选池实时异动、龙虎榜与竞价提醒脉冲")
async def get_watchlist_pulse(db: AsyncSession = Depends(get_db)):
    rows = (await db.execute(select(WatchlistItem))).scalars().all()
    items = [{"stock_code": r.stock_code, "stock_name": r.stock_name} for r in rows]
    return await hithink_finance_service.get_watchlist_pulse(items)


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


@router.get("/department/{department_id}", summary="获取龙虎榜营业部经典战绩与历史上榜记录")
async def get_department_detail(
    department_id: str,
    page: int = Query(1, ge=1),
    size: int = Query(30, ge=1, le=100),
    min_net_buy_amount: Optional[float] = Query(None, description="最小净买额(元)"),
    sort_field: str = Query("trade_date", description="trade_date / change_ratio / net_buy_amount"),
    sort_dir: str = Query("desc", description="asc / desc"),
    force: bool = Query(False),
):
    try:
        classic_res = await hithink_finance_service.get_department_classic_record(
            department_id,
            force=force,
        )
        history_res = await hithink_finance_service.get_department_history(
            department_id,
            page=page,
            size=size,
            min_net_buy_amount=min_net_buy_amount,
            sort_field=sort_field,
            sort_dir=sort_dir,
            force=force,
        )
        return {
            "department_id": department_id,
            "classic": classic_res.get("data") or {},
            "history": history_res.get("data") or {},
            "cache_hit": bool(classic_res.get("cache_hit") and history_res.get("cache_hit")),
        }
    except HiThinkFinanceError as exc:
        _raise_http(exc)


@router.get("/stock/{stock_code}/profile", summary="获取个股行情快照、集合竞价诊断、估值、监管异动与历史龙虎榜打点")
async def get_stock_profile_bundle(
    stock_code: str,
    force: bool = Query(False),
):
    if not hithink_finance_service.is_configured():
        raise HTTPException(status_code=503, detail="未配置同花顺金融数据 API Key（HITHINK_FINANCE_API_KEY）")
    return await hithink_finance_service.get_stock_profile_bundle(stock_code, force=force)


@router.get("/stock/{stock_code}/financials", summary="按需获取个股估值、核心财务指标与利润表趋势")
async def get_stock_financials_bundle(
    stock_code: str,
    period: str = Query("quarterly", description="quarterly 季报 / annual 年报"),
    force: bool = Query(False),
):
    if not hithink_finance_service.is_configured():
        raise HTTPException(status_code=503, detail="未配置同花顺金融数据 API Key（HITHINK_FINANCE_API_KEY）")
    return await hithink_finance_service.get_stock_financials_bundle(
        stock_code,
        period=period,
        force=force,
    )


@router.get("/stock/{stock_code}/capital-flow", summary="获取个股近15日主力/超大单/大单/散户资金流向")
async def get_stock_capital_flow(
    stock_code: str,
    days: int = Query(15, ge=5, le=30),
):
    return await hithink_finance_service.get_stock_capital_flow(stock_code, days=days)


@router.get("/stock/{stock_code}/intel", summary="获取个股同花顺五合一情报档案（异动/公告/分时新闻/人气趋势/龙虎榜）")
async def get_stock_intel_bundle(
    stock_code: str,
    trade_date: Optional[str] = Query(None, description="龙虎榜交易日期 YYYY-MM-DD"),
    force: bool = Query(False),
):
    if not hithink_finance_service.is_configured():
        raise HTTPException(status_code=503, detail="未配置同花顺金融数据 API Key（HITHINK_FINANCE_API_KEY）")
    return await hithink_finance_service.get_stock_intel_bundle(
        stock_code,
        trade_date=trade_date,
        force=force,
    )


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


@router.get("/notice/{seq}", summary="获取个股公告 AI 解读详情")
async def get_notice_detail(
    seq: str,
    force: bool = Query(False),
):
    try:
        return await hithink_finance_service.get_notice_detail(seq, force=force)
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


@router.get("/skyrocket", summary="获取同花顺官方热股飙升榜（小时榜/日榜）")
async def get_skyrocket_list(
    period: str = Query("hour", description="hour 小时榜 / day 日榜"),
    limit: int = Query(50, ge=1, le=100),
    force: bool = Query(False),
):
    try:
        return await hithink_finance_service.get_skyrocket_list(
            period=period,
            limit=limit,
            force=force,
        )
    except HiThinkFinanceError as exc:
        _raise_http(exc)


@router.get("/anomalies", summary="获取盘中个股异动解读列表")
async def get_anomaly_list(
    tag_codes: Optional[str] = Query(None, description="逗号分隔标签码，如 LIMIT_UP,RAPID_RALLY"),
    force: bool = Query(False),
):
    try:
        return await hithink_finance_service.get_anomaly_analysis_list(
            tag_codes=tag_codes,
            force=force,
        )
    except HiThinkFinanceError as exc:
        _raise_http(exc)


@router.get("/flash", summary="获取 7x24 实时财经快讯")
async def get_news_flash(
    tag_id: int = Query(21103, description="21103 A股 / 21111 异动 / 34843 公告 / 21105 港股 / 21107 美股"),
    seq: str = Query("0", description="翻页游标，首页传 0"),
    force: bool = Query(False),
):
    try:
        return await hithink_finance_service.get_news_flash(
            tag_id=tag_id,
            seq=seq,
            force=force,
        )
    except HiThinkFinanceError as exc:
        _raise_http(exc)


@router.get("/topics", summary="获取同花顺热门深度专题（含事件传导链）")
async def get_hot_topics(
    limit: int = Query(10, ge=1, le=20),
    important_only: bool = Query(False),
    force: bool = Query(False),
):
    try:
        return await hithink_finance_service.get_hot_topics(
            limit=limit,
            important_only=important_only,
            force=force,
        )
    except HiThinkFinanceError as exc:
        _raise_http(exc)


@router.post("/watchlist-notice-scan", summary="自选池一键公告扫雷（检查近期风险关键词公告）")
async def scan_watchlist_notices(payload: WatchlistNoticeScanRequest):
    if not hithink_finance_service.is_configured():
        raise HTTPException(status_code=503, detail="未配置同花顺金融数据 API Key（HITHINK_FINANCE_API_KEY）")
    return await hithink_finance_service.scan_watchlist_notices(
        payload.stock_codes,
        days=payload.days,
        force=payload.force,
    )
