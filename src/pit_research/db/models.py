from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Computed,
    Date,
    DateTime,
    Double,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, TSTZRANGE, ExcludeConstraint
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Entity(Base):
    __tablename__ = "entities"

    entity_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    entity_type: Mapped[str] = mapped_column(Text, nullable=False)
    primary_country: Mapped[str] = mapped_column(Text, nullable=False)
    cik: Mapped[str | None] = mapped_column(Text, nullable=True, unique=True)
    isin: Mapped[str | None] = mapped_column(Text, nullable=True)
    cin: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    source_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(Text, nullable=False)

    __table_args__ = (
        CheckConstraint("entity_type IN ('EQUITY', 'ETF', 'INDEX')", name="ck_entities_type"),
        CheckConstraint("primary_country IN ('US', 'IN')", name="ck_entities_country"),
        UniqueConstraint("source_provider", "source_record_id", name="uq_entities_source"),
    )


class EntityMetadataHistory(Base):
    __tablename__ = "entity_metadata_history"

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    legal_name: Mapped[str] = mapped_column(Text, nullable=False)
    sector: Mapped[str | None] = mapped_column(Text, nullable=True)
    industry: Mapped[str | None] = mapped_column(Text, nullable=True)
    listing_status: Mapped[str] = mapped_column(Text, nullable=False)
    delisted_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    primary_exchange: Mapped[str] = mapped_column(Text, nullable=False)
    currency: Mapped[str] = mapped_column(Text, nullable=False)
    valid_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    valid_to: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    validity_range: Mapped[Any] = mapped_column(
        TSTZRANGE,
        Computed("tstzrange(valid_from, valid_to, '[)')", persisted=True),
        nullable=False,
    )
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    source_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    source_published_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_timezone: Mapped[str] = mapped_column(Text, nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(Text, nullable=False)
    data_quality_status: Mapped[str] = mapped_column(Text, nullable=False, default="VERIFIED")

    __table_args__ = (
        CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_entity_meta_interval"),
        CheckConstraint(
            "listing_status IN ('ACTIVE', 'DELISTED', 'SUSPENDED', 'MERGED', 'ACQUIRED')",
            name="ck_entity_meta_status",
        ),
        ExcludeConstraint(
            ("entity_id", "="),
            ("validity_range", "&&"),
            name="excl_entity_meta_no_overlap",
            using="gist",
        ),
        UniqueConstraint("entity_id", "valid_from", "source_provider", "source_record_id", name="uq_entity_meta_src"),
        Index("ix_entity_meta_validity_gist", "validity_range", postgresql_using="gist"),
    )


class SecurityIdentifier(Base):
    __tablename__ = "security_identifiers"

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    exchange: Mapped[str] = mapped_column(Text, nullable=False)
    id_type: Mapped[str] = mapped_column(Text, nullable=False)
    id_value: Mapped[str] = mapped_column(Text, nullable=False)
    valid_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    valid_to: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    validity_range: Mapped[Any] = mapped_column(
        TSTZRANGE,
        Computed("tstzrange(valid_from, valid_to, '[)')", persisted=True),
        nullable=False,
    )
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    source_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(Text, nullable=False)
    data_quality_status: Mapped[str] = mapped_column(Text, nullable=False, default="VERIFIED")

    __table_args__ = (
        CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_sec_id_interval"),
        CheckConstraint(
            "id_type IN ('TICKER', 'CUSIP', 'ISIN', 'FIGI', 'NSE_SYMBOL', 'BSE_SCRIP', 'CIK')",
            name="ck_sec_id_type",
        ),
        ExcludeConstraint(
            ("entity_id", "="),
            ("exchange", "="),
            ("id_type", "="),
            ("validity_range", "&&"),
            name="excl_sec_id_entity_no_overlap",
            using="gist",
        ),
        ExcludeConstraint(
            ("exchange", "="),
            ("id_type", "="),
            ("id_value", "="),
            ("validity_range", "&&"),
            name="excl_sec_id_symbol_no_overlap",
            using="gist",
        ),
        Index("ix_sec_id_lookup", "exchange", "id_type", "id_value"),
    )


class CorporateAction(Base):
    __tablename__ = "corporate_actions"

    action_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    action_type: Mapped[str] = mapped_column(Text, nullable=False)
    ex_date: Mapped[date] = mapped_column(Date, nullable=False)
    record_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    pay_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    effective_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    announced_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    ratio_numerator: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    ratio_denominator: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    cash_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    currency: Mapped[str | None] = mapped_column(Text, nullable=True)
    adjustment_methodology: Mapped[str] = mapped_column(Text, nullable=False)
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    source_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    source_published_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_timezone: Mapped[str] = mapped_column(Text, nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(Text, nullable=False)
    data_quality_status: Mapped[str] = mapped_column(Text, nullable=False, default="VERIFIED")

    __table_args__ = (
        CheckConstraint(
            "action_type IN ('SPLIT', 'REVERSE_SPLIT', 'CASH_DIVIDEND', 'STOCK_DIVIDEND', "
            "'BONUS', 'RIGHTS', 'MERGER', 'SPINOFF', 'DELISTING', 'SYMBOL_CHANGE')",
            name="ck_corp_action_type",
        ),
        UniqueConstraint(
            "entity_id",
            "action_type",
            "ex_date",
            "source_provider",
            "source_record_id",
            name="uq_corp_actions_idempotent",
        ),
        Index("ix_corp_actions_entity_exdate", "entity_id", "ex_date"),
    )


class ExchangeSession(Base):
    __tablename__ = "exchange_sessions"

    exchange: Mapped[str] = mapped_column(Text, primary_key=True)
    session_date: Mapped[date] = mapped_column(Date, primary_key=True)
    timezone: Mapped[str] = mapped_column(Text, nullable=False)
    pre_market_open_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    session_open_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    session_close_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    post_market_close_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    is_trading_day: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_half_day: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    session_type: Mapped[str] = mapped_column(Text, nullable=False)
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        CheckConstraint(
            "session_type IN ('REGULAR', 'HALF_DAY', 'SPECIAL', 'HOLIDAY')",
            name="ck_exchange_session_type",
        ),
        Index("ix_exchange_sessions_open_utc", "exchange", "session_open_utc"),
    )


class CalendarOverride(Base):
    __tablename__ = "calendar_overrides"

    override_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    exchange: Mapped[str] = mapped_column(Text, nullable=False)
    session_date: Mapped[date] = mapped_column(Date, nullable=False)
    override_action: Mapped[str] = mapped_column(Text, nullable=False)
    session_open_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    session_close_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())

    __table_args__ = (
        CheckConstraint(
            "override_action IN ('ADD_SPECIAL_SESSION', 'CLOSE_SESSION', 'MODIFY_HOURS')",
            name="ck_calendar_override_action",
        ),
        UniqueConstraint("exchange", "session_date", name="uq_calendar_override_exch_date"),
    )


class OhlcvDaily(Base):
    __tablename__ = "ohlcv_daily"

    entity_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("entities.entity_id", ondelete="RESTRICT"), primary_key=True
    )
    exchange: Mapped[str] = mapped_column(Text, primary_key=True)
    trade_ts_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    adjustment_methodology: Mapped[str] = mapped_column(Text, primary_key=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False)
    open: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    high: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    low: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    close: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    adj_close: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    volume: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    currency: Mapped[str] = mapped_column(Text, nullable=False)
    is_missing: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    source_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(Text, nullable=False)
    data_quality_status: Mapped[str] = mapped_column(Text, nullable=False, default="VERIFIED")

    __table_args__ = (
        CheckConstraint(
            "adjustment_methodology IN ('RAW_UNADJUSTED', 'SPLIT_ONLY', 'SPLIT_AND_DIVIDEND_TOTAL_RETURN')",
            name="ck_ohlcv_adjustment_method",
        ),
        Index("ix_ohlcv_entity_date", "entity_id", "trade_date"),
    )


class UniverseMembership(Base):
    __tablename__ = "universe_membership"

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    universe_name: Mapped[str] = mapped_column(Text, nullable=False)
    entity_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    market: Mapped[str] = mapped_column(Text, nullable=False)
    membership_status: Mapped[str] = mapped_column(Text, nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    valid_from: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    valid_to: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    validity_range: Mapped[Any] = mapped_column(
        TSTZRANGE,
        Computed("tstzrange(valid_from, valid_to, '[)')", persisted=True),
        nullable=False,
    )
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    source_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(Text, nullable=False)

    __table_args__ = (
        CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_universe_interval"),
        CheckConstraint("market IN ('US', 'IN')", name="ck_universe_market"),
        CheckConstraint(
            "membership_status IN ('INCLUDED', 'DELISTED', 'EXCLUDED')",
            name="ck_universe_status",
        ),
        ExcludeConstraint(
            ("universe_name", "="),
            ("entity_id", "="),
            ("validity_range", "&&"),
            name="excl_universe_no_overlap",
            using="gist",
        ),
        Index("ix_universe_lookup", "universe_name", "market"),
    )


class Filing(Base):
    __tablename__ = "filings"

    filing_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    market: Mapped[str] = mapped_column(Text, nullable=False)
    exchange: Mapped[str] = mapped_column(Text, nullable=False)
    filing_type: Mapped[str] = mapped_column(Text, nullable=False)
    headline: Mapped[str | None] = mapped_column(Text, nullable=True)
    period_end_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    source_published_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_timezone: Mapped[str] = mapped_column(Text, nullable=False)
    published_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    next_exec_session_open_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    next_exec_session_date: Mapped[date] = mapped_column(Date, nullable=False)
    source_provider: Mapped[str] = mapped_column(Text, nullable=False)
    source_record_id: Mapped[str] = mapped_column(Text, nullable=False)
    source_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(Text, nullable=False)
    data_quality_status: Mapped[str] = mapped_column(Text, nullable=False, default="VERIFIED")

    __table_args__ = (
        CheckConstraint("market IN ('US', 'IN')", name="ck_filings_market"),
        CheckConstraint(
            "next_exec_session_open_utc >= published_at_utc",
            name="ck_filings_no_lookahead",
        ),
        UniqueConstraint("source_provider", "source_record_id", name="uq_filings_idempotent"),
        Index("ix_filings_entity_exec", "entity_id", "next_exec_session_open_utc"),
        Index("ix_filings_type_pub", "filing_type", "published_at_utc"),
    )


class DataQualityAudit(Base):
    __tablename__ = "data_quality_audit"

    audit_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    run_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    checked_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    entity_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("entities.entity_id", ondelete="SET NULL"), nullable=True
    )
    exchange: Mapped[str | None] = mapped_column(Text, nullable=True)
    domain: Mapped[str] = mapped_column(Text, nullable=False)
    check_name: Mapped[str] = mapped_column(Text, nullable=False)
    severity: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    details: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    source_provider: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        CheckConstraint(
            "domain IN ('PRICES', 'IDENTIFIERS', 'CORPORATE_ACTIONS', 'FILINGS', 'CALENDAR', 'UNIVERSE')",
            name="ck_dq_domain",
        ),
        CheckConstraint("severity IN ('INFO', 'WARNING', 'ERROR', 'CRITICAL')", name="ck_dq_severity"),
        CheckConstraint("status IN ('PASS', 'FAIL', 'BLOCKED', 'SKIPPED')", name="ck_dq_status"),
        Index("ix_dq_run_status", "run_id", "status"),
    )


class EventStudyRun(Base):
    __tablename__ = "event_study_runs"

    run_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    market: Mapped[str] = mapped_column(Text, nullable=False)
    benchmark_entity_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    model_type: Mapped[str] = mapped_column(Text, nullable=False)
    return_type: Mapped[str] = mapped_column(Text, nullable=False)
    estimation_start: Mapped[int] = mapped_column(Integer, nullable=False)
    estimation_end: Mapped[int] = mapped_column(Integer, nullable=False)
    event_start: Mapped[int] = mapped_column(Integer, nullable=False)
    event_end: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    parameters: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    summary_stats: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(Text, nullable=False, default="COMPLETED")

    __table_args__ = (
        CheckConstraint(
            "model_type IN ('MARKET_MODEL', 'MARKET_ADJUSTED', 'MEAN_ADJUSTED')",
            name="ck_es_model_type",
        ),
        CheckConstraint("return_type IN ('SIMPLE', 'LOG')", name="ck_es_return_type"),
        CheckConstraint("estimation_start < estimation_end", name="ck_es_est_window"),
        CheckConstraint("event_start <= 0 AND event_end >= 0", name="ck_es_event_window"),
    )


class EventStudyObservation(Base):
    __tablename__ = "event_study_observations"

    obs_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    run_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("event_study_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    filing_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("filings.filing_id", ondelete="RESTRICT"), nullable=False
    )
    entity_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    event_date: Mapped[date] = mapped_column(Date, nullable=False)
    next_exec_session_open_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    rel_day: Mapped[int] = mapped_column(Integer, nullable=False)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False)
    stock_return: Mapped[float] = mapped_column(Double, nullable=False)
    benchmark_return: Mapped[float] = mapped_column(Double, nullable=False)
    expected_return: Mapped[float] = mapped_column(Double, nullable=False)
    abnormal_return: Mapped[float] = mapped_column(Double, nullable=False)
    cumulative_abnormal_return: Mapped[float] = mapped_column(Double, nullable=False)
    buy_and_hold_abnormal_return: Mapped[float] = mapped_column(Double, nullable=False)
    alpha: Mapped[float | None] = mapped_column(Double, nullable=True)
    beta: Mapped[float | None] = mapped_column(Double, nullable=True)
    estimation_obs_count: Mapped[int] = mapped_column(Integer, nullable=False)
    data_quality_status: Mapped[str] = mapped_column(Text, nullable=False, default="VERIFIED")

    __table_args__ = (
        UniqueConstraint("run_id", "filing_id", "rel_day", name="uq_es_obs_run_filing_day"),
        Index("ix_es_obs_run_day", "run_id", "rel_day"),
    )
