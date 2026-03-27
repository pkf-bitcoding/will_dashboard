from datetime import UTC, datetime

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
)
from sqlalchemy.dialects.postgresql import JSON
from sqlalchemy.orm import DeclarativeBase, relationship


class Base(DeclarativeBase):
    pass


class AccountStat(Base):
    __tablename__ = "account_stats"

    stat_id = Column(Integer, primary_key=True, autoincrement=True)
    stat_name = Column(String, nullable=False, unique=True, index=True)
    stat_value = Column(Float, nullable=False)
    created_at = Column(
        DateTime, default=lambda: datetime.now(UTC).replace(tzinfo=None), nullable=False
    )
    updated_at = Column(
        DateTime,
        default=lambda: datetime.now(UTC).replace(tzinfo=None),
        onupdate=lambda: datetime.now(UTC).replace(tzinfo=None),
        nullable=False,
        index=True,
    )

    __table_args__ = (
        Index("idx_account_stat_updated", "updated_at"),
    )


class PublicMarket(Base):
    __tablename__ = "public_markets"

    market_id = Column(String, primary_key=True)
    condition_id = Column(String(66), unique=True, nullable=False, index=True)
    question = Column(Text, nullable=True)
    slug = Column(String(300), nullable=True, index=True)
    event_id = Column(String(20), nullable=True)
    yes_token_id = Column(String(80), nullable=True)
    no_token_id = Column(String(80), nullable=True)
    outcomes = Column(JSON, nullable=True)
    is_financial = Column(Boolean, default=False, index=True)
    neg_risk = Column(Boolean, default=False)
    end_date = Column(DateTime, nullable=True)
    resolution_source = Column(String(500), nullable=True)
    image = Column(String(500), nullable=True)
    tags_raw = Column(JSON, nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(UTC).replace(tzinfo=None))
    updated_at = Column(
        DateTime,
        default=lambda: datetime.now(UTC).replace(tzinfo=None),
        onupdate=lambda: datetime.now(UTC).replace(tzinfo=None),
    )

    trades = relationship("PublicTrade", back_populates="market")


class PublicTrade(Base):
    __tablename__ = "public_trades"

    trade_id = Column(Integer, primary_key=True, autoincrement=True)
    event_id = Column(String(200), unique=True, nullable=False, index=True)
    transaction_hash = Column(String(66), index=True)
    market_id = Column(String, ForeignKey("public_markets.market_id"), nullable=True, index=True)
    condition_id = Column(String(66), index=True)
    timestamp = Column(DateTime, index=True)
    maker = Column(String(42))
    taker = Column(String(42))
    wallet_address = Column(String(42), index=True)
    side = Column(String(4))
    token_id = Column(String(80), index=True)
    usdc_amount = Column(Numeric(18, 6))
    token_amount = Column(Numeric(18, 6))
    price = Column(Numeric(10, 6))
    fee = Column(Numeric(18, 6), default=0)
    is_financial = Column(Boolean, default=False, index=True)
    outcome_label = Column(String(50), nullable=True)
    resolved_outcome = Column(String(100), nullable=True)
    symbol = Column(String(300), nullable=True, index=True)
    raw_maker_asset_id = Column(String(80), nullable=True)
    raw_taker_asset_id = Column(String(80), nullable=True)
    raw_maker_amount = Column(String(30), nullable=True)
    raw_taker_amount = Column(String(30), nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(UTC).replace(tzinfo=None))

    market = relationship("PublicMarket", back_populates="trades")

    __table_args__ = (
        Index("ix_public_trades_wallet_ts", "wallet_address", "timestamp"),
        Index("ix_public_trades_financial_ts", "is_financial", "timestamp"),
    )
