"""
Level-2 视觉取数、四维全景连拍、全天大单分时拆解与盘中时间机器回放接口。
"""
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import FileResponse, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.services.l2_agent_service import L2AgentError, PANORAMA_VIEWS, l2_agent_service
from app.services.l2_archive_service import l2_archive_service

router = APIRouter()


@router.get("/status", summary="检查 L2 视觉取数容器健康状态与资源占用")
async def get_l2_agent_status():
    return await l2_agent_service.get_status()


@router.get("/snap/{stock_code}", summary="实时切换股票并返回高清无损 L2 盘口/分时/大委托/净挂净撤/F2分价 PNG")
async def get_l2_snapshot_png(
    stock_code: str,
    region: str = Query(
        "full",
        description="full | intraday | orderbook | deals | big_entrust | jgjs | price_vol",
    ),
    force: bool = Query(False, description="是否跳过缓存强制重截"),
    wait_ms: int = Query(1600, ge=400, le=5000, description="切票后最大等待渲染毫秒数"),
):
    try:
        png_bytes, meta_headers = await l2_agent_service.capture_snapshot_png(
            stock_code,
            region=region,
            force=force,
            wait_ms=wait_ms,
        )
    except L2AgentError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc

    return Response(
        content=png_bytes,
        media_type="image/png",
        headers={
            **meta_headers,
            "Cache-Control": "no-store",
        },
    )


@router.post("/panorama/{stock_code}", summary="一键四维全景连拍（全景主图 + 净挂净撤 + F2全天分价表）")
async def capture_l2_panorama(
    stock_code: str,
    force: bool = Query(False, description="是否跳过 15 秒缓存强制重拍"),
    save_to_timeline: bool = Query(False, description="是否同时将本次全景主图归档到今日时间轴"),
):
    try:
        res = await l2_agent_service.capture_panorama(stock_code, force=force)
        if save_to_timeline:
            img = l2_agent_service.get_cached_panorama_image(stock_code, "overview")
            if img:
                meta = res.get("meta") or {}
                archived = l2_archive_service.save_png_bytes(
                    stock_code,
                    img,
                    trigger_type="panorama",
                    trigger_label="四维全景归档",
                    window_title=meta.get("window_title", ""),
                    latency_ms=int(meta.get("latency_ms") or 0),
                )
                res["archived"] = archived
        return res
    except L2AgentError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@router.get("/panorama/{stock_code}/{view}", summary="获取四维全景连拍缓存的无损 PNG")
async def get_l2_panorama_image(stock_code: str, view: str):
    if view not in PANORAMA_VIEWS:
        raise HTTPException(status_code=400, detail="view 必须为 overview | jgjs | price_vol")
    img = l2_agent_service.get_cached_panorama_image(stock_code, view)
    if not img:
        try:
            await l2_agent_service.capture_panorama(stock_code, force=False)
            img = l2_agent_service.get_cached_panorama_image(stock_code, view)
        except L2AgentError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
    if not img:
        raise HTTPException(status_code=404, detail="全景截图不存在")
    return Response(content=img, media_type="image/png", headers={"Cache-Control": "no-store"})


@router.get("/big-ticks/{stock_code}", summary="获取个股全天 09:25-15:00 分时段大单拆解与15秒爆发簇")
async def get_l2_full_day_big_ticks(
    stock_code: str,
    min_wan: float = Query(100.0, ge=10.0, le=5000.0, description="大单金额门槛(万元)"),
    force: bool = Query(False),
):
    try:
        return await l2_agent_service.fetch_full_day_big_orders(
            stock_code, min_amount_wan=min_wan, force=force
        )
    except L2AgentError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@router.get("/timeline/{stock_code}", summary="获取个股盘中 L2 时间机器归档列表")
async def get_l2_timeline(
    stock_code: str,
    trade_date: Optional[str] = Query(None, description="YYYY-MM-DD，默认最近有归档的交易日"),
):
    try:
        return l2_archive_service.list_timeline(stock_code, trade_date=trade_date)
    except L2AgentError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@router.get("/timeline/{stock_code}/image/{filename}", summary="读取归档的 L2 时间轴快照 PNG")
async def get_l2_timeline_image(
    stock_code: str,
    filename: str,
    trade_date: Optional[str] = Query(None),
):
    try:
        path = l2_archive_service.get_archive_image_path(
            stock_code, filename, trade_date=trade_date
        )
        return FileResponse(path, media_type="image/png")
    except L2AgentError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@router.post("/timeline/{stock_code}/capture", summary="立即手动定格并归档当前 L2 盘口快照到时间轴")
async def capture_l2_timeline_now(
    stock_code: str,
    label: str = Query("手动定格", max_length=24),
):
    try:
        return await l2_archive_service.capture_and_archive(
            stock_code,
            trigger_type="manual",
            trigger_label=label,
            force=True,
        )
    except L2AgentError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@router.get("/packet/{stock_code}", summary="获取个股双源融合诊断数据包（全天大单+竞价+资金+龙虎榜+L2元信息）")
async def get_l2_analysis_packet(
    stock_code: str,
    include_image: bool = Query(False, description="是否同时附带 base64 高清截图（供外部 AI 一次拉取）"),
    region: str = Query("full", description="full | intraday | orderbook | deals | big_entrust | bundle"),
    force: bool = Query(False, description="是否跳过缓存强制刷新"),
    db: AsyncSession = Depends(get_db),
):
    try:
        packet = await l2_agent_service.build_analysis_packet(
            stock_code,
            db=db,
            include_image=include_image,
            region=region,
            force=force,
        )
        packet["timeline"] = l2_archive_service.list_timeline(stock_code)
        return packet
    except L2AgentError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
