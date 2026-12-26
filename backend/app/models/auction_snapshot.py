"""Persistent 09:15 / 09:20 / 09:25 auction checkpoint snapshots for sealing-order evolution."""
from datetime import datetime

from sqlalchemy import Column, DateTime, Float, Index, Integer, JSON, String, UniqueConstraint

from app.database import Base


class AuctionCheckpointSnapshot(Base):
    """Stores 09:15 / 09:20 / 09:25 auction bid/seal evolution per stock per trade date."""

    __tablename__ = "auction_checkpoint_snapshots"

    id = Column(Integer, primary_key=True, autoincrement=True)
    trade_date = Column(String(10), nullable=False, index=True, comment="交易日期 YYYY-MM-DD")
    checkpoint = Column(String(8), nullable=False, index=True, comment="采样节点: 0915 / 0920 / 0925")
    stock_code = Column(String(10), nullable=False, index=True, comment="6位股票代码")
    stock_name = Column(String(60), nullable=False, default="", comment="股票简称")
    direction = Column(String(8), nullable=False, default="up", comment="方向: up 多头 / down 空头")
    auction_price = Column(Float, nullable=True, comment="竞价匹配价")
    auction_pct = Column(Float, nullable=True, comment="竞价涨跌幅(%)")
    auction_amount = Column(Float, nullable=True, comment="竞价成交/匹配额(元)")
    auction_unmatched = Column(Float, nullable=True, comment="未匹配量(手/股)")
    seal_amount_yuan = Column(Float, nullable=True, comment="估算封单额(元)")
    float_market_cap = Column(Float, nullable=True, comment="流通市值(元)")
    board_label = Column(String(32), nullable=False, default="", comment="连板/昨板标签")
    concepts_json = Column(JSON, nullable=False, default=list, comment="题材标签列表")
    updated_at = Column(DateTime, nullable=False, default=datetime.now, onupdate=datetime.now)

    __table_args__ = (
        UniqueConstraint("trade_date", "checkpoint", "stock_code", name="uq_auction_ckpt_date_time_code"),
        Index("ix_auction_ckpt_date_dir", "trade_date", "direction"),
    )
