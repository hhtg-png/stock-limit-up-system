"""
Level-2 视觉取数与双源融合 AI 诊断接口。
"""
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.services.l2_agent_service import L2AgentError, l2_agent_service

router = APIRouter()


@router.get("/status", summary="检查 L2 视觉取数容器健康状态与资源占用")
async def get_l2_agent_status():
    return await l2_agent_service.get_status()


@router.get("/snap/{stock_code}", summary="实时切换股票并返回高清无损 L2 盘口/分时/大单 PNG")
async def get_l2_snapshot_png(
    stock_code: str,
    region: str = Query("full", description="full | intraday | orderbook | deals"),
    force: bool = Query(False, description="是否跳过 8 秒缓存强制重截"),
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


@router.get("/packet/{stock_code}", summary="获取个股双源融合诊断数据包（结构化竞价/资金/龙虎榜 + L2 视觉元信息）")
async def get_l2_analysis_packet(
    stock_code: str,
    include_image: bool = Query(False, description="是否同时附带 base64 高清截图（供外部 AI 一次拉取）"),
    region: str = Query("full", description="full | intraday | orderbook | deals | bundle"),
    force: bool = Query(False, description="是否跳过缓存强制刷新"),
    db: AsyncSession = Depends(get_db),
):
    try:
        return await l2_agent_service.build_analysis_packet(
            stock_code,
            db=db,
            include_image=include_image,
            region=region,
            force=force,
        )
    except L2AgentError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
