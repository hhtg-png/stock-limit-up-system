"""Schemas for live stream review summaries."""
from datetime import date, datetime
from typing import List, Optional

from pydantic import BaseModel, ConfigDict, Field


class LiveReviewSectorItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    attitude: str = Field(default="中性", max_length=40)
    summary: str = Field(default="")
    stocks: List[str] = Field(default_factory=list)


class LiveReviewStockItem(BaseModel):
    name: str = Field(..., min_length=1, max_length=80)
    code: str = Field(default="", max_length=20)
    attitude: str = Field(default="中性", max_length=40)
    summary: str = Field(default="")


class LiveReviewUpsertRequest(BaseModel):
    model_config = ConfigDict(protected_namespaces=())

    anchor_name: str = Field(default="陆家嘴徐哥", min_length=1, max_length=80)
    live_date: date
    title: str = Field(default="", max_length=255)
    overview: str = Field(default="")
    index_view: str = Field(default="")
    sentiment_view: str = Field(default="")
    next_day_plan: str = Field(default="")
    risk_warning: str = Field(default="")
    sectors: List[LiveReviewSectorItem] = Field(default_factory=list)
    stocks: List[LiveReviewStockItem] = Field(default_factory=list)
    key_quotes: List[str] = Field(default_factory=list)
    raw_markdown: str = Field(default="")
    source_files: List[str] = Field(default_factory=list)
    transcript_chars: int = Field(default=0, ge=0)
    model_name: str = Field(default="antigravity", max_length=80)


class LiveReviewItemResponse(BaseModel):
    model_config = ConfigDict(protected_namespaces=())

    id: int
    anchor_name: str
    live_date: date
    title: str
    overview: str
    index_view: str
    sentiment_view: str
    next_day_plan: str
    risk_warning: str
    sectors: List[LiveReviewSectorItem] = Field(default_factory=list)
    stocks: List[LiveReviewStockItem] = Field(default_factory=list)
    key_quotes: List[str] = Field(default_factory=list)
    raw_markdown: str
    source_files: List[str] = Field(default_factory=list)
    transcript_chars: int
    model_name: str
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class LiveReviewAnchorStat(BaseModel):
    anchor_name: str
    count: int
    latest_date: Optional[date] = None
