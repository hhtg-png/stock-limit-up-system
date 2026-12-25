"""Multi-source A-share hot rank API."""
from fastapi import APIRouter, Query

from app.services.hot_rank_service import hot_rank_service

router = APIRouter()


@router.get("/summary", summary="获取多源A股人气榜汇总与概念热度")
async def get_hot_rank_summary(
    force: bool = Query(False, description="是否跳过缓存强制刷新"),
):
    return await hot_rank_service.get_summary(force=force)
