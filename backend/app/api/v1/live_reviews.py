"""Live stream review summary API."""
from datetime import date, datetime
from typing import Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from sqlalchemy import desc, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import get_db
from app.models.live_review import LiveStreamSummary
from app.schemas.live_review import (
    LiveReviewAnchorStat,
    LiveReviewItemResponse,
    LiveReviewUpsertRequest,
)

router = APIRouter()


def _verify_write_token(x_live_review_token: Optional[str]) -> None:
    expected = (settings.LIVE_REVIEW_PUSH_TOKEN or "").strip()
    if expected and (x_live_review_token or "").strip() != expected:
        raise HTTPException(status_code=403, detail="Invalid live review push token")


def _serialize_summary(row: LiveStreamSummary) -> LiveReviewItemResponse:
    return LiveReviewItemResponse(
        id=row.id,
        anchor_name=row.anchor_name,
        live_date=row.live_date,
        title=row.title or "",
        overview=row.overview or "",
        index_view=row.index_view or "",
        sentiment_view=row.sentiment_view or "",
        next_day_plan=row.next_day_plan or "",
        risk_warning=row.risk_warning or "",
        sectors=row.sectors_json or [],
        stocks=row.stocks_json or [],
        key_quotes=row.key_quotes_json or [],
        raw_markdown=row.raw_markdown or "",
        source_files=row.source_files_json or [],
        transcript_chars=row.transcript_chars or 0,
        model_name=row.model_name or "",
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


@router.get("/anchors", summary="获取直播复盘主播列表")
async def list_anchors(db: AsyncSession = Depends(get_db)):
    stmt = (
        select(
            LiveStreamSummary.anchor_name,
            func.count(LiveStreamSummary.id).label("cnt"),
            func.max(LiveStreamSummary.live_date).label("latest_date"),
        )
        .group_by(LiveStreamSummary.anchor_name)
        .order_by(desc("latest_date"), LiveStreamSummary.anchor_name)
    )
    rows = (await db.execute(stmt)).all()
    items = [
        LiveReviewAnchorStat(
            anchor_name=row.anchor_name,
            count=int(row.cnt or 0),
            latest_date=row.latest_date,
        ).model_dump(mode="json")
        for row in rows
    ]
    return {"items": items}


@router.get("/dates", summary="获取某主播已同步的复盘日期列表")
async def list_summary_dates(
    anchor_name: str = Query("陆家嘴徐哥", description="主播名称"),
    db: AsyncSession = Depends(get_db),
):
    stmt = (
        select(LiveStreamSummary.live_date)
        .where(LiveStreamSummary.anchor_name == anchor_name.strip())
        .order_by(desc(LiveStreamSummary.live_date))
    )
    dates = [d.isoformat() for d in (await db.execute(stmt)).scalars().all()]
    return {"anchor_name": anchor_name.strip(), "dates": dates}


@router.get("/latest", summary="获取最新一期直播复盘")
async def get_latest_summary(
    anchor_name: Optional[str] = Query(None, description="主播名称，不传则返回全站最新"),
    db: AsyncSession = Depends(get_db),
):
    stmt = select(LiveStreamSummary)
    if anchor_name and anchor_name.strip():
        stmt = stmt.where(LiveStreamSummary.anchor_name == anchor_name.strip())
    stmt = stmt.order_by(desc(LiveStreamSummary.live_date), desc(LiveStreamSummary.id)).limit(1)
    row = (await db.execute(stmt)).scalar_one_or_none()
    if row is None:
        return {"item": None}
    return {"item": _serialize_summary(row).model_dump(mode="json")}


@router.get("", summary="获取直播复盘列表")
async def list_summaries(
    anchor_name: Optional[str] = Query(None, description="按主播筛选"),
    keyword: Optional[str] = Query(None, description="按标题/观点/板块/个股/正文关键词搜索"),
    limit: int = Query(30, ge=1, le=200),
    offset: int = Query(0, ge=0),
    db: AsyncSession = Depends(get_db),
):
    stmt = select(LiveStreamSummary)
    count_stmt = select(func.count(LiveStreamSummary.id))

    if anchor_name and anchor_name.strip():
        anchor = anchor_name.strip()
        stmt = stmt.where(LiveStreamSummary.anchor_name == anchor)
        count_stmt = count_stmt.where(LiveStreamSummary.anchor_name == anchor)

    if keyword and keyword.strip():
        kw = f"%{keyword.strip()}%"
        cond = or_(
            LiveStreamSummary.title.ilike(kw),
            LiveStreamSummary.overview.ilike(kw),
            LiveStreamSummary.index_view.ilike(kw),
            LiveStreamSummary.sentiment_view.ilike(kw),
            LiveStreamSummary.next_day_plan.ilike(kw),
            LiveStreamSummary.risk_warning.ilike(kw),
            LiveStreamSummary.raw_markdown.ilike(kw),
        )
        stmt = stmt.where(cond)
        count_stmt = count_stmt.where(cond)

    total = int((await db.execute(count_stmt)).scalar_one() or 0)
    rows = (
        await db.execute(
            stmt.order_by(desc(LiveStreamSummary.live_date), desc(LiveStreamSummary.id))
            .offset(offset)
            .limit(limit)
        )
    ).scalars().all()

    return {
        "total": total,
        "items": [_serialize_summary(row).model_dump(mode="json") for row in rows],
    }


@router.get("/{live_date}", summary="按日期获取直播复盘详情")
async def get_summary_by_date(
    live_date: date,
    anchor_name: str = Query("陆家嘴徐哥", description="主播名称"),
    db: AsyncSession = Depends(get_db),
):
    stmt = select(LiveStreamSummary).where(
        LiveStreamSummary.anchor_name == anchor_name.strip(),
        LiveStreamSummary.live_date == live_date,
    )
    row = (await db.execute(stmt)).scalar_one_or_none()
    if row is None:
        raise HTTPException(status_code=404, detail="Live stream summary not found")
    return {"item": _serialize_summary(row).model_dump(mode="json")}


@router.post("", summary="写入或更新直播复盘总结")
async def upsert_summary(
    payload: LiveReviewUpsertRequest,
    x_live_review_token: Optional[str] = Header(default=None, alias="X-Live-Review-Token"),
    db: AsyncSession = Depends(get_db),
):
    _verify_write_token(x_live_review_token)

    anchor = payload.anchor_name.strip()
    stmt = select(LiveStreamSummary).where(
        LiveStreamSummary.anchor_name == anchor,
        LiveStreamSummary.live_date == payload.live_date,
    )
    existing = (await db.execute(stmt)).scalar_one_or_none()

    title = payload.title.strip() or f"{anchor} {payload.live_date.isoformat()} 直播复盘"
    sectors_data = [item.model_dump() for item in payload.sectors]
    stocks_data = [item.model_dump() for item in payload.stocks]
    quotes_data = [q.strip() for q in payload.key_quotes if q and q.strip()]
    source_files_data = [f.strip() for f in payload.source_files if f and f.strip()]
    now = datetime.now()

    if existing is None:
        row = LiveStreamSummary(
            anchor_name=anchor,
            live_date=payload.live_date,
            title=title,
            overview=payload.overview.strip(),
            index_view=payload.index_view.strip(),
            sentiment_view=payload.sentiment_view.strip(),
            next_day_plan=payload.next_day_plan.strip(),
            risk_warning=payload.risk_warning.strip(),
            sectors_json=sectors_data,
            stocks_json=stocks_data,
            key_quotes_json=quotes_data,
            raw_markdown=payload.raw_markdown.strip(),
            source_files_json=source_files_data,
            transcript_chars=payload.transcript_chars,
            model_name=payload.model_name.strip() or "antigravity",
            created_at=now,
            updated_at=now,
        )
        db.add(row)
        action = "created"
    else:
        existing.title = title
        existing.overview = payload.overview.strip()
        existing.index_view = payload.index_view.strip()
        existing.sentiment_view = payload.sentiment_view.strip()
        existing.next_day_plan = payload.next_day_plan.strip()
        existing.risk_warning = payload.risk_warning.strip()
        existing.sectors_json = sectors_data
        existing.stocks_json = stocks_data
        existing.key_quotes_json = quotes_data
        existing.raw_markdown = payload.raw_markdown.strip()
        existing.source_files_json = source_files_data
        existing.transcript_chars = payload.transcript_chars
        existing.model_name = payload.model_name.strip() or "antigravity"
        existing.updated_at = now
        row = existing
        action = "updated"

    await db.commit()
    await db.refresh(row)
    return {
        "action": action,
        "item": _serialize_summary(row).model_dump(mode="json"),
    }


@router.delete("/{summary_id}", summary="删除指定直播复盘")
async def delete_summary(
    summary_id: int,
    x_live_review_token: Optional[str] = Header(default=None, alias="X-Live-Review-Token"),
    db: AsyncSession = Depends(get_db),
):
    _verify_write_token(x_live_review_token)

    row = await db.get(LiveStreamSummary, summary_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Live stream summary not found")
    await db.delete(row)
    await db.commit()
    return {"deleted": True, "id": summary_id}
