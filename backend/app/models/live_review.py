"""Live stream review summary model."""
from datetime import datetime

from sqlalchemy import Column, Date, DateTime, Integer, JSON, String, Text, UniqueConstraint

from app.database import Base


class LiveStreamSummary(Base):
    """Structured daily summary distilled from live stream transcripts."""

    __tablename__ = "live_stream_summaries"
    __table_args__ = (
        UniqueConstraint("anchor_name", "live_date", name="uq_live_stream_summary_anchor_date"),
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    anchor_name = Column(String(80), nullable=False, index=True)
    live_date = Column(Date, nullable=False, index=True)
    title = Column(String(255), default="", nullable=False)
    overview = Column(Text, default="", nullable=False)
    index_view = Column(Text, default="", nullable=False)
    sentiment_view = Column(Text, default="", nullable=False)
    next_day_plan = Column(Text, default="", nullable=False)
    risk_warning = Column(Text, default="", nullable=False)
    sectors_json = Column(JSON, default=list, nullable=False)
    stocks_json = Column(JSON, default=list, nullable=False)
    key_quotes_json = Column(JSON, default=list, nullable=False)
    raw_markdown = Column(Text, default="", nullable=False)
    source_files_json = Column(JSON, default=list, nullable=False)
    transcript_chars = Column(Integer, default=0, nullable=False)
    model_name = Column(String(80), default="antigravity", nullable=False)
    created_at = Column(DateTime, default=datetime.now, nullable=False)
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, nullable=False)
