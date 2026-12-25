"""Cross-page watchlist model for tracking focus stocks across review and intraday sessions."""
from datetime import datetime

from sqlalchemy import Column, DateTime, Integer, String, Text, UniqueConstraint

from app.database import Base


class WatchlistItem(Base):
    """Persisted focus stock with group tag and note."""

    __tablename__ = "watchlist_items"
    __table_args__ = (
        UniqueConstraint("stock_code", name="uq_watchlist_item_stock_code"),
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    stock_code = Column(String(12), nullable=False, index=True)
    stock_name = Column(String(80), default="", nullable=False)
    group_name = Column(String(40), default="明日核心", nullable=False, index=True)
    note = Column(Text, default="", nullable=False)
    source_page = Column(String(40), default="", nullable=False)
    created_at = Column(DateTime, default=datetime.now, nullable=False)
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, nullable=False)
