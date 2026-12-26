"""Persistent daily archive for HiThink official Financial-API snapshots."""
from sqlalchemy import Column, DateTime, Index, Integer, JSON, String, UniqueConstraint
from sqlalchemy.sql import func

from app.database import Base


class HiThinkDailyArchive(Base):
    """Stores daily official HiThink snapshots in SQLite/PostgreSQL to conserve API quota."""

    __tablename__ = "hithink_daily_archives"

    id = Column(Integer, primary_key=True, autoincrement=True)
    archive_type = Column(String(48), nullable=False, index=True, comment="归档类型: lhb_all/lhb_org/lhb_hot_money/limit_stats/auction_opp")
    trade_date = Column(String(10), nullable=False, index=True, comment="交易日期 YYYY-MM-DD")
    payload_json = Column(JSON, nullable=False, default=dict, comment="原始 data 载荷")
    created_at = Column(DateTime, nullable=False, server_default=func.now())
    updated_at = Column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())

    __table_args__ = (
        UniqueConstraint("archive_type", "trade_date", name="uq_hithink_archive_type_date"),
        Index("ix_hithink_archive_type_date", "archive_type", "trade_date"),
    )
