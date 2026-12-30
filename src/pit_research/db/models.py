import json
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    CHAR,
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    Double,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.mysql import DATETIME as MYSQL_DATETIME
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from pit_research.db.types import UtcDateTime, UuidChar


class Base(DeclarativeBase):
    pass


class Entity(Base):
    __tablename__ = "entities"

    entity_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    entity_type: Mapped[str] = mapped_column(String(32), nullable=False)
    primary_country: Mapped[str] = mapped_column(String(8), nullable=False)
    legal_name: Mapped[str] = mapped_column(String(255), nullable=False)
    country: Mapped[str] = mapped_column(CHAR(2), nullable=False)
    sector: Mapped[str | None] = mapped_column(String(128), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="ACTIVE")
    cik: Mapped[str | None] = mapped_column(String(32), nullable=True, unique=True)
    isin: Mapped[str | None] = mapped_column(String(32), nullable=True)
    cin: Mapped[str | None] = mapped_column(String(32), nullable=True)
    created_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    updated_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6))
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_record_id: Mapped[str] = mapped_column(String(128), nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)

    __table_args__ = (
        CheckConstraint("entity_type IN ('EQUITY', 'ETF', 'INDEX')", name="ck_entities_type"),
        CheckConstraint("primary_country IN ('US', 'IN')", name="ck_entities_country"),
        CheckConstraint(
            "status IN ('ACTIVE', 'DELISTED', 'MERGED', 'ACQUIRED', 'SUSPENDED', 'RECONSTRUCTED')",
            name="ck_entities_status",
        ),
        UniqueConstraint("source_provider", "source_record_id", name="uq_entities_source"),
        Index("ix_entities_country", "country"),
        Index("ix_entities_sector", "sector"),
        Index("ix_entities_status", "status"),
    )


class EntityMetadataHistory(Base):
    __tablename__ = "entity_metadata_history"

    id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    legal_name: Mapped[str] = mapped_column(String(255), nullable=False)
    sector: Mapped[str | None] = mapped_column(String(128), nullable=True)
    industry: Mapped[str | None] = mapped_column(String(128), nullable=True)
    listing_status: Mapped[str] = mapped_column(String(32), nullable=False)
    delisted_reason: Mapped[str | None] = mapped_column(String(255), nullable=True)
    primary_exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    currency: Mapped[str] = mapped_column(String(8), nullable=False)
    valid_from: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    valid_to: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_record_id: Mapped[str] = mapped_column(String(128), nullable=False)
    source_published_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    source_timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    data_quality_status: Mapped[str] = mapped_column(String(32), nullable=False, default="VERIFIED")

    __table_args__ = (
        CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_entity_meta_interval"),
        CheckConstraint(
            "listing_status IN ('ACTIVE', 'DELISTED', 'SUSPENDED', 'MERGED', 'ACQUIRED')",
            name="ck_entity_meta_status",
        ),
        UniqueConstraint(
            "entity_id",
            "valid_from",
            "source_provider",
            "source_record_id",
            name="uq_entity_meta_src",
        ),
        Index("ix_entity_meta_validity", "entity_id", "valid_from", "valid_to"),
    )


class SecurityIdentifier(Base):
    __tablename__ = "security_identifiers"

    identifier_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    isin: Mapped[str | None] = mapped_column(String(32), nullable=True)
    ticker: Mapped[str | None] = mapped_column(String(64), nullable=True)
    cik: Mapped[str | None] = mapped_column(String(32), nullable=True)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    valid_from: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    valid_to: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    created_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6))
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_record_id: Mapped[str] = mapped_column(String(128), nullable=False)
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    data_quality_status: Mapped[str] = mapped_column(String(32), nullable=False, default="VERIFIED")

    __table_args__ = (
        CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_sec_id_interval"),
        Index("ix_sec_id_ticker_exch", "ticker", "exchange", "valid_from", "valid_to"),
        Index("ix_sec_id_isin_exch", "isin", "exchange", "valid_from", "valid_to"),
        Index("ix_sec_id_cik", "cik", "valid_from", "valid_to"),
        Index("ix_sec_id_entity_exch", "entity_id", "exchange", "valid_from", "valid_to"),
    )


class CorporateAction(Base):
    __tablename__ = "corporate_actions"

    action_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    action_type: Mapped[str] = mapped_column(String(32), nullable=False)
    ex_date: Mapped[date] = mapped_column(Date, nullable=False)
    record_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    pay_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    announced_at: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    effective_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    source_published_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    split_ratio: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    ratio_numerator: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    ratio_denominator: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    cash_amount: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    currency: Mapped[str | None] = mapped_column(String(8), nullable=True)
    previous_entity_id: Mapped[UUID | None] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=True
    )
    successor_entity_id: Mapped[UUID | None] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=True
    )
    adjustment_methodology: Mapped[str] = mapped_column(String(64), nullable=False)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_record_id: Mapped[str] = mapped_column(String(128), nullable=False)
    source_timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    data_quality_status: Mapped[str] = mapped_column(String(32), nullable=False, default="VERIFIED")
    metadata_json: Mapped[dict[str, Any]] = mapped_column("metadata", JSON, nullable=False, default=dict)

    __table_args__ = (
        CheckConstraint(
            "action_type IN ('SPLIT', 'REVERSE_SPLIT', 'MERGER', 'DEMERGER', 'ACQUISITION', "
            "'SPINOFF', 'FACE_VALUE_CHANGE', 'RECONSTRUCTION', 'RESTRUCTURING', 'CASH_DIVIDEND', "
            "'STOCK_DIVIDEND', 'BONUS', 'RIGHTS', 'DELISTING', 'SYMBOL_CHANGE')",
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


class ExchangeCalendar(Base):
    __tablename__ = "exchange_calendar"

    session_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    session_date: Mapped[date] = mapped_column(Date, nullable=False)
    timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    session_type: Mapped[str] = mapped_column(String(32), nullable=False)
    market_open_local: Mapped[datetime | None] = mapped_column(MYSQL_DATETIME(fsp=6), nullable=True)
    market_close_local: Mapped[datetime | None] = mapped_column(MYSQL_DATETIME(fsp=6), nullable=True)
    pre_market_open_utc: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    session_open_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    session_close_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    post_market_close_utc: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    is_trading_day: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_half_day: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    calendar_source: Mapped[str] = mapped_column(String(64), nullable=False)
    calendar_version: Mapped[str] = mapped_column(String(64), nullable=False)
    last_verified_at: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    notes: Mapped[str | None] = mapped_column(String(255), nullable=True)

    __table_args__ = (
        CheckConstraint(
            "session_type IN ('REGULAR', 'HALF_DAY', 'SPECIAL', 'HOLIDAY')",
            name="ck_exch_cal_session_type",
        ),
        CheckConstraint(
            "is_trading_day = 0 OR session_close_utc > session_open_utc",
            name="ck_exch_cal_open_before_close",
        ),
        UniqueConstraint("exchange", "session_date", "session_type", name="uq_exch_cal_exch_date_type"),
        Index("ix_exch_cal_open_utc", "exchange", "is_trading_day", "session_open_utc"),
        Index("ix_exch_cal_date", "exchange", "session_date"),
    )


ExchangeSession = ExchangeCalendar


class CalendarOverride(Base):
    __tablename__ = "calendar_overrides"

    override_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    session_date: Mapped[date] = mapped_column(Date, nullable=False)
    override_action: Mapped[str] = mapped_column(String(32), nullable=False)
    session_open_utc: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    session_close_utc: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    reason: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )

    __table_args__ = (
        CheckConstraint(
            "override_action IN ('ADD_SPECIAL_SESSION', 'CLOSE_SESSION', 'MODIFY_HOURS')",
            name="ck_calendar_override_action",
        ),
        UniqueConstraint("exchange", "session_date", name="uq_calendar_override_exch_date"),
    )


class EodPrice(Base):
    __tablename__ = "eod_prices"

    entity_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True)
    exchange: Mapped[str] = mapped_column(String(16), primary_key=True)
    timestamp: Mapped[datetime] = mapped_column(UtcDateTime(), primary_key=True)
    adjustment_method: Mapped[str] = mapped_column(String(64), primary_key=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False)
    open: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    high: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    low: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    close: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    volume: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    adjusted_close: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    split_factor: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    face_value: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    currency: Mapped[str] = mapped_column(String(8), nullable=False)
    is_missing: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_record_id: Mapped[str] = mapped_column(String(128), nullable=False)
    retrieved_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6))
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    data_quality_status: Mapped[str] = mapped_column(String(32), nullable=False, default="VERIFIED")

    __table_args__ = (
        CheckConstraint(
            "adjustment_method IN ('RAW_UNADJUSTED', 'SPLIT_ONLY', 'SPLIT_AND_DIVIDEND_TOTAL_RETURN')",
            name="ck_eod_adjustment_method",
        ),
        Index("ix_eod_entity_ts", "entity_id", "timestamp"),
        Index("ix_eod_exchange_ts", "exchange", "timestamp"),
        Index("ix_eod_entity_date", "entity_id", "trade_date"),
    )


OhlcvDaily = EodPrice


class UniverseMembership(Base):
    __tablename__ = "universe_membership"

    id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    universe_name: Mapped[str] = mapped_column(String(64), nullable=False)
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    market: Mapped[str] = mapped_column(String(8), nullable=False)
    membership_status: Mapped[str] = mapped_column(String(32), nullable=False)
    membership_basis: Mapped[str] = mapped_column(
        String(64), nullable=False, default="SELECTED_RESEARCH_SAMPLE"
    )
    reason: Mapped[str] = mapped_column(String(255), nullable=False)
    valid_from: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    valid_to: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_record_id: Mapped[str] = mapped_column(String(128), nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    raw_payload_ref: Mapped[str] = mapped_column(Text, nullable=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)

    __table_args__ = (
        CheckConstraint("valid_to IS NULL OR valid_to > valid_from", name="ck_universe_interval"),
        CheckConstraint("market IN ('US', 'IN')", name="ck_universe_market"),
        CheckConstraint(
            "membership_status IN ('INCLUDED', 'DELISTED', 'EXCLUDED')",
            name="ck_universe_status",
        ),
        CheckConstraint(
            "membership_basis IN ('CURRENT_INDEX_CONSTITUENT', 'HISTORICAL_INDEX_CONSTITUENT', "
            "'SELECTED_RESEARCH_SAMPLE')",
            name="ck_universe_basis",
        ),
        Index("ix_universe_lookup", "universe_name", "market", "entity_id", "valid_from"),
    )


class Filing(Base):
    __tablename__ = "filings"

    filing_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    market: Mapped[str] = mapped_column(String(8), nullable=False)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    filing_type: Mapped[str] = mapped_column(String(64), nullable=False)
    accession_number: Mapped[str | None] = mapped_column(String(64), nullable=True)
    headline: Mapped[str | None] = mapped_column(Text, nullable=True)
    reporting_period_end: Mapped[date | None] = mapped_column(Date, nullable=True)
    source_published_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    source_timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    published_at_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    next_exec_session_open_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    next_exec_session_date: Mapped[date] = mapped_column(Date, nullable=False)
    calendar_version: Mapped[str | None] = mapped_column(String(64), nullable=True)
    calendar_session_id: Mapped[UUID | None] = mapped_column(UuidChar(), nullable=True)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_record_id: Mapped[str] = mapped_column(String(128), nullable=False)
    source_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    retrieved_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6))
    raw_payload_reference: Mapped[str] = mapped_column(Text, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)
    ingestion_status: Mapped[str] = mapped_column(String(32), nullable=False, default="VERIFIED")
    document_metadata: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)

    __table_args__ = (
        CheckConstraint("market IN ('US', 'IN')", name="ck_filings_market"),
        CheckConstraint("next_exec_session_open_utc >= published_at_utc", name="ck_filings_no_lookahead"),
        UniqueConstraint("source_provider", "source_record_id", name="uq_filings_idempotent"),
        UniqueConstraint("source_provider", "accession_number", name="uq_filings_provider_accession"),
        Index("ix_filings_entity_exec", "entity_id", "next_exec_session_open_utc"),
        Index("ix_filings_type_pub", "filing_type", "published_at_utc"),
    )


class ExecutionMappingAudit(Base):
    __tablename__ = "execution_mapping_audit"

    mapping_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    filing_id: Mapped[UUID | None] = mapped_column(
        UuidChar(), ForeignKey("filings.filing_id", ondelete="CASCADE"), nullable=True
    )
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    published_at_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    next_exec_session_open_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    next_exec_session_date: Mapped[date] = mapped_column(Date, nullable=False)
    calendar_session_id: Mapped[UUID | None] = mapped_column(UuidChar(), nullable=True)
    calendar_source: Mapped[str] = mapped_column(String(64), nullable=False)
    calendar_version: Mapped[str] = mapped_column(String(64), nullable=False)
    mapped_at_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6))

    __table_args__ = (
        CheckConstraint(
            "next_exec_session_open_utc >= published_at_utc",
            name="ck_exec_map_no_lookahead",
        ),
        Index("ix_exec_map_filing", "filing_id", "mapped_at_utc"),
    )


class DataQualityAudit(Base):
    __tablename__ = "data_quality_audit"

    audit_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    run_id: Mapped[UUID] = mapped_column(UuidChar(), nullable=False)
    checked_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    entity_id: Mapped[UUID | None] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="SET NULL"), nullable=True
    )
    exchange: Mapped[str | None] = mapped_column(String(16), nullable=True)
    domain: Mapped[str] = mapped_column(String(32), nullable=False)
    check_name: Mapped[str] = mapped_column(String(128), nullable=False)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    details: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    source_provider: Mapped[str | None] = mapped_column(String(64), nullable=True)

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

    run_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    market: Mapped[str] = mapped_column(String(8), nullable=False)
    benchmark_entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    model_type: Mapped[str] = mapped_column(String(32), nullable=False)
    return_type: Mapped[str] = mapped_column(String(16), nullable=False)
    estimation_start: Mapped[int] = mapped_column(Integer, nullable=False)
    estimation_end: Mapped[int] = mapped_column(Integer, nullable=False)
    event_start: Mapped[int] = mapped_column(Integer, nullable=False)
    event_end: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    parameters: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    summary_stats: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="COMPLETED")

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

    obs_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    run_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("event_study_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    filing_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("filings.filing_id", ondelete="RESTRICT"), nullable=False
    )
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    event_date: Mapped[date] = mapped_column(Date, nullable=False)
    next_exec_session_open_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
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
    data_quality_status: Mapped[str] = mapped_column(String(32), nullable=False, default="VERIFIED")

    __table_args__ = (
        UniqueConstraint("run_id", "filing_id", "rel_day", name="uq_es_obs_run_filing_day"),
        Index("ix_es_obs_run_day", "run_id", "rel_day"),
    )


class IngestionRun(Base):
    __tablename__ = "ingestion_runs"

    run_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    pipeline_name: Mapped[str] = mapped_column(String(64), nullable=False)
    market: Mapped[str] = mapped_column(String(16), nullable=False)
    universe_name: Mapped[str | None] = mapped_column(String(64), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="RUNNING")
    started_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    finished_at_utc: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    lookback_days: Mapped[int] = mapped_column(Integer, nullable=False, default=730)
    entities_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    entities_succeeded: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    entities_partial: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    entities_blocked: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    entities_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    filings_ingested: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    ohlcv_bars_ingested: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    corporate_actions_ingested: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    missing_bars_flagged: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    metrics_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    error_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)

    __table_args__ = (
        CheckConstraint("market IN ('US', 'IN', 'ALL')", name="ck_ing_runs_market"),
        CheckConstraint(
            "status IN ('RUNNING', 'OK', 'PARTIAL', 'BLOCKED', 'FAILED')",
            name="ck_ing_runs_status",
        ),
        Index("ix_ing_runs_market_started", "market", "started_at_utc"),
        Index("ix_ing_runs_status", "status"),
    )


class IngestionCheckpoint(Base):
    __tablename__ = "ingestion_checkpoints"

    checkpoint_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    run_id: Mapped[UUID | None] = mapped_column(
        UuidChar(), ForeignKey("ingestion_runs.run_id", ondelete="SET NULL"), nullable=True
    )
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    market: Mapped[str] = mapped_column(String(8), nullable=False)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    data_domain: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    failure_reason: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_cursor: Mapped[str | None] = mapped_column(String(255), nullable=True)
    last_source_date: Mapped[date | None] = mapped_column(Date, nullable=True)
    records_ingested: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    records_rejected: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_attempt_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    last_success_utc: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    details_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)

    __table_args__ = (
        CheckConstraint("market IN ('US', 'IN')", name="ck_ing_ckpt_market"),
        CheckConstraint(
            "data_domain IN ('FILINGS', 'PRICES', 'CORPORATE_ACTIONS')",
            name="ck_ing_ckpt_domain",
        ),
        CheckConstraint(
            "status IN ('OK', 'PARTIAL', 'BLOCKED', 'FAILED')",
            name="ck_ing_ckpt_status",
        ),
        CheckConstraint(
            "failure_reason IS NULL OR failure_reason IN "
            "('NO_SOURCE_RECORD', 'SOURCE_INACCESSIBLE', 'UNSUPPORTED_IDENTIFIER', "
            "'HISTORICAL_COVERAGE_UNAVAILABLE', 'PARSING_FAILURE')",
            name="ck_ing_ckpt_failure_reason",
        ),
        UniqueConstraint(
            "entity_id",
            "exchange",
            "source_provider",
            "data_domain",
            name="uq_ing_ckpt_entity_provider_domain",
        ),
        Index("ix_ing_ckpt_status_domain", "status", "data_domain"),
        Index("ix_ing_ckpt_run", "run_id"),
    )


class EventStudyResultRecord(Base):
    __tablename__ = "event_study_results"

    result_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    event_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("filings.filing_id", ondelete="CASCADE"), nullable=False
    )
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    event_anchor_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    benchmark_id: Mapped[str] = mapped_column(String(64), nullable=False)
    sector_benchmark_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    horizon_days: Mapped[int] = mapped_column(Integer, nullable=False)
    market_adjusted_ar: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    sector_adjusted_ar: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    market_car: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    sector_car: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    market_bhar: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    sector_bhar: Mapped[Decimal | None] = mapped_column(Numeric(18, 8), nullable=True)
    delisted_in_window: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    suspended_in_window: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    missing_price_data: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    missing_benchmark_data: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    corporate_action_in_window: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    result_status: Mapped[str] = mapped_column(String(32), nullable=False)
    data_quality_flags: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    calculation_version: Mapped[str] = mapped_column(String(32), nullable=False)
    calculated_at: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )

    __table_args__ = (
        CheckConstraint("horizon_days >= 0", name="ck_es_results_horizon"),
        CheckConstraint(
            "result_status IN ('COMPLETE', 'INCOMPLETE', 'DELISTED_PARTIAL', "
            "'SUSPENDED_PARTIAL', 'NO_BENCHMARK_DATA', 'LOOKAHEAD_REJECTED', 'INVALID_PRICE')",
            name="ck_es_results_status",
        ),
        UniqueConstraint(
            "event_id",
            "horizon_days",
            "benchmark_id",
            "calculation_version",
            name="uq_es_results_idempotent",
        ),
        Index("ix_es_results_entity_anchor", "entity_id", "event_anchor_utc"),
        Index("ix_es_results_status_horizon", "result_status", "horizon_days"),
    )


def _default_flag_type_from_ctx(ctx: Any) -> str:
    params = ctx.get_current_parameters()
    return str(params.get("rule_id") or "")


def _default_severity_score_from_ctx(ctx: Any) -> Decimal:
    params = ctx.get_current_parameters()
    val = params.get("score")
    if val is None:
        return Decimal("0.000000")
    return Decimal(str(val))


def _default_severity_level_from_ctx(ctx: Any) -> str:
    params = ctx.get_current_parameters()
    return str(params.get("severity") or "LOW")


def _default_filed_at_from_ctx(ctx: Any) -> datetime:
    params = ctx.get_current_parameters()
    val = params.get("published_at_utc")
    if isinstance(val, datetime):
        return val if val.tzinfo is not None else val.replace(tzinfo=UTC)
    return datetime.now(UTC)


def _default_source_ref_from_ctx(ctx: Any) -> str:
    params = ctx.get_current_parameters()
    return str(params.get("raw_payload_reference") or "")[:512]


def _default_evidence_from_ctx(ctx: Any) -> dict[str, Any]:
    params = ctx.get_current_parameters()
    val = params.get("evidence_json")
    if isinstance(val, dict):
        return dict(val)
    if isinstance(val, str):
        try:
            loaded = json.loads(val)
            if isinstance(loaded, dict):
                return loaded
        except json.JSONDecodeError:
            return {}
    return {}


def _default_ts_from_ctx(ctx: Any) -> datetime:
    params = ctx.get_current_parameters()
    val = params.get("retrieved_at_utc")
    if isinstance(val, datetime):
        return val if val.tzinfo is not None else val.replace(tzinfo=UTC)
    return datetime.now(UTC)


def _default_flag_status_from_ctx(ctx: Any) -> str:
    params = ctx.get_current_parameters()
    status = str(params.get("detection_status") or "TRIGGERED")
    return {
        "TRIGGERED": "ACTIVE",
        "INDETERMINATE_MISSING_DATA": "INDETERMINATE",
        "CLEARED": "CLEARED",
    }.get(status, "ACTIVE")


class ForensicRuleVersion(Base):
    __tablename__ = "forensic_rule_versions"

    rule_uid: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    rule_id: Mapped[str] = mapped_column(String(64), nullable=False)
    flag_type: Mapped[str] = mapped_column(
        String(64), nullable=False, default=_default_flag_type_from_ctx, server_default=""
    )
    rule_version: Mapped[str] = mapped_column(String(32), nullable=False)
    detector_version: Mapped[str] = mapped_column(
        String(32), nullable=False, default="phase2_v1.0.0", server_default="phase2_v1.0.0"
    )
    market: Mapped[str] = mapped_column(String(8), nullable=False)
    category: Mapped[str] = mapped_column(String(32), nullable=False)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    threshold_value: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    metric_unit: Mapped[str | None] = mapped_column(String(32), nullable=True)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    parameters_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    valid_from: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    valid_to: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )

    __table_args__ = (
        CheckConstraint("valid_to > valid_from", name="ck_forensic_rules_interval"),
        CheckConstraint("market IN ('US', 'IN', 'ALL')", name="ck_forensic_rules_market"),
        CheckConstraint(
            "category IN ('RESTATEMENT', 'LATE_FILING', 'AUDITOR', 'ACCRUALS_XBRL', "
            "'INSIDER_PLEDGE', 'GOVERNANCE', 'RATING_DISTRESS')",
            name="ck_forensic_rules_category",
        ),
        CheckConstraint(
            "severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')",
            name="ck_forensic_rules_severity",
        ),
        UniqueConstraint("rule_id", "rule_version", name="uq_forensic_rule_version"),
        Index("ix_forensic_rules_market_cat", "market", "category"),
    )


class ForensicFlag(Base):
    __tablename__ = "forensic_flags"

    flag_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    filing_id: Mapped[UUID | None] = mapped_column(
        UuidChar(), ForeignKey("filings.filing_id", ondelete="SET NULL"), nullable=True
    )
    flag_type: Mapped[str] = mapped_column(
        String(64), nullable=False, default=_default_flag_type_from_ctx, server_default=""
    )
    market: Mapped[str] = mapped_column(String(8), nullable=False)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    rule_id: Mapped[str] = mapped_column(String(64), nullable=False)
    rule_version: Mapped[str] = mapped_column(String(32), nullable=False)
    detector_version: Mapped[str] = mapped_column(
        String(32), nullable=False, default="phase2_v1.0.0", server_default="phase2_v1.0.0"
    )
    category: Mapped[str] = mapped_column(String(32), nullable=False)
    severity: Mapped[str] = mapped_column(String(16), nullable=False)
    severity_score: Mapped[Decimal] = mapped_column(
        Numeric(12, 6), nullable=False, default=_default_severity_score_from_ctx, server_default="0.000000"
    )
    severity_level: Mapped[str] = mapped_column(
        String(16), nullable=False, default=_default_severity_level_from_ctx, server_default="LOW"
    )
    score: Mapped[Decimal | None] = mapped_column(Numeric(12, 6), nullable=True)
    metric_value: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    threshold_value: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True)
    metric_unit: Mapped[str | None] = mapped_column(String(32), nullable=True)
    filed_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(),
        nullable=False,
        default=_default_filed_at_from_ctx,
        server_default=text("'1970-01-01 00:00:00.000000'"),
    )
    source_published_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    source_timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    published_at_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    next_exec_session_open_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    reporting_period_end: Mapped[date | None] = mapped_column(Date, nullable=True)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_record_id: Mapped[str] = mapped_column(String(192), nullable=False)
    source_ref: Mapped[str] = mapped_column(
        String(512), nullable=False, default=_default_source_ref_from_ctx, server_default=""
    )
    evidence_summary: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    evidence: Mapped[dict[str, Any]] = mapped_column(
        JSON, nullable=False, default=_default_evidence_from_ctx, server_default=text("('{}')")
    )
    raw_payload_reference: Mapped[str] = mapped_column(Text, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    first_detected_at: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, default=_default_ts_from_ctx, server_default=func.utc_timestamp(6)
    )
    last_verified_at: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, default=_default_ts_from_ctx, server_default=func.utc_timestamp(6)
    )
    detection_status: Mapped[str] = mapped_column(String(32), nullable=False, default="TRIGGERED")
    flag_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default=_default_flag_status_from_ctx, server_default="ACTIVE"
    )

    __table_args__ = (
        CheckConstraint("market IN ('US', 'IN')", name="ck_forensic_flags_market"),
        CheckConstraint(
            "next_exec_session_open_utc >= published_at_utc",
            name="ck_forensic_flags_no_lookahead",
        ),
        CheckConstraint(
            "next_exec_session_open_utc >= filed_at_utc",
            name="ck_ff_no_lookahead_filed",
        ),
        CheckConstraint(
            "severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')",
            name="ck_forensic_flags_severity",
        ),
        CheckConstraint(
            "severity_level IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')",
            name="ck_ff_severity_level",
        ),
        CheckConstraint(
            "severity_score >= 0",
            name="ck_ff_severity_score",
        ),
        CheckConstraint(
            "detection_status IN ('TRIGGERED', 'INDETERMINATE_MISSING_DATA', 'CLEARED')",
            name="ck_forensic_flags_status",
        ),
        CheckConstraint(
            "flag_status IN ('ACTIVE', 'INDETERMINATE', 'CLEARED', 'SUPERSEDED', 'SOURCE_UNAVAILABLE')",
            name="ck_ff_flag_status",
        ),
        UniqueConstraint(
            "entity_id",
            "rule_id",
            "rule_version",
            "source_provider",
            "source_record_id",
            name="uq_forensic_flags_idempotent",
        ),
        UniqueConstraint(
            "entity_id",
            "flag_type",
            "rule_version",
            "source_provider",
            "source_record_id",
            name="uq_ff_source_step1",
        ),
        Index("ix_forensic_flags_entity_exec", "entity_id", "next_exec_session_open_utc"),
        Index("ix_forensic_flags_rule_cat", "rule_id", "category", "severity"),
        Index("ix_ff_entity_time", "entity_id", "next_exec_session_open_utc"),
        Index("ix_ff_market_type", "market", "flag_type"),
    )


class MacroFactorSeries(Base):
    __tablename__ = "macro_factor_series"

    factor_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    market: Mapped[str] = mapped_column(String(16), nullable=False)
    frequency: Mapped[str] = mapped_column(String(16), nullable=False)
    units: Mapped[str] = mapped_column(String(32), nullable=False)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_ticker: Mapped[str] = mapped_column(String(64), nullable=False)
    publication_lag_days: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )

    __table_args__ = (
        CheckConstraint("market IN ('US', 'IN', 'GLOBAL')", name="ck_macro_series_market"),
        CheckConstraint("frequency IN ('DAILY', 'MONTHLY')", name="ck_macro_series_freq"),
        CheckConstraint("publication_lag_days >= 0", name="ck_macro_series_lag"),
    )


class MacroFactor(Base):
    __tablename__ = "macro_factors"

    factor_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    factor_code: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    factor_name: Mapped[str] = mapped_column(String(128), nullable=False)
    factor_category: Mapped[str] = mapped_column(String(32), nullable=False)
    measurement_unit: Mapped[str] = mapped_column(String(32), nullable=False)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    source_series_id: Mapped[str] = mapped_column(String(64), nullable=False)
    source_timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    frequency: Mapped[str] = mapped_column(String(16), nullable=False)
    market_calendar: Mapped[str] = mapped_column(String(16), nullable=False)
    transformation_method: Mapped[str] = mapped_column(String(32), nullable=False)
    publication_lag_days: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )

    __table_args__ = (
        CheckConstraint(
            "factor_category IN ('COMMODITY', 'CURRENCY', 'INTEREST_RATE', "
            "'MARKET_INDEX', 'POLICY', 'REVENUE_GEOGRAPHY')",
            name="ck_mf_category",
        ),
        CheckConstraint(
            "frequency IN ('DAILY', 'WEEKLY', 'MONTHLY', 'QUARTERLY', 'EVENT_DRIVEN')",
            name="ck_mf_frequency",
        ),
        CheckConstraint(
            "transformation_method IN ('SIMPLE_RETURN', 'LOG_RETURN', 'FIRST_DIFF', 'PCT_CHANGE', 'LEVEL')",
            name="ck_mf_transform",
        ),
        CheckConstraint("publication_lag_days >= 0", name="ck_mf_lag"),
        Index("ix_mf_category_active", "factor_category", "is_active"),
    )


class MacroFactorObservation(Base):
    __tablename__ = "macro_factor_observations"

    obs_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    observation_id: Mapped[UUID] = mapped_column(UuidChar(), nullable=False, unique=True, default=uuid4)
    factor_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("macro_factor_series.factor_id", ondelete="RESTRICT"), nullable=False
    )
    factor_code: Mapped[str] = mapped_column(String(64), nullable=False)
    observation_date: Mapped[date] = mapped_column(Date, nullable=False)
    value: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    observation_value: Mapped[Decimal | None] = mapped_column(Numeric(20, 8), nullable=True)
    return_1d: Mapped[float | None] = mapped_column(Double, nullable=True)
    market_close_utc: Mapped[datetime | None] = mapped_column(UtcDateTime(), nullable=True)
    source_published_at: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    source_timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    published_at_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    source_published_at_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    retrieved_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    source_record_id: Mapped[str] = mapped_column(String(128), nullable=False)
    revision_number: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    source_provider: Mapped[str] = mapped_column(String(64), nullable=False)
    data_quality_status: Mapped[str] = mapped_column(String(32), nullable=False, default="VERIFIED")
    raw_payload_reference: Mapped[str] = mapped_column(Text, nullable=False)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    is_missing: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    processing_version: Mapped[str] = mapped_column(String(32), nullable=False)

    __table_args__ = (
        CheckConstraint("revision_number >= 1", name="ck_macro_obs_revision"),
        CheckConstraint(
            "data_quality_status IN ('VERIFIED', 'MISSING', 'PROVISIONAL', 'REVISED', 'STALE')",
            name="ck_macro_obs_dq_status",
        ),
        UniqueConstraint(
            "factor_id",
            "observation_date",
            "revision_number",
            "source_provider",
            name="uq_macro_obs_vintage",
        ),
        Index("ix_macro_obs_factor_pub", "factor_id", "published_at_utc"),
        Index("ix_macro_obs_date", "observation_date"),
        Index("ix_macro_obs_code_pub", "factor_code", "source_published_at_utc", "revision_number"),
    )


class EntityMacroExposure(Base):
    __tablename__ = "entity_macro_exposure"

    exposure_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    factor_code: Mapped[str] = mapped_column(
        String(64), ForeignKey("macro_factors.factor_code", ondelete="RESTRICT"), nullable=False
    )
    exposure_category: Mapped[str] = mapped_column(String(32), nullable=False)
    valid_from: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    valid_to: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    expected_sign: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    revenue_share_pct: Mapped[Decimal | None] = mapped_column(Numeric(8, 4), nullable=True)
    exposure_weight: Mapped[Decimal | None] = mapped_column(Numeric(10, 6), nullable=True)
    reported_currency: Mapped[str | None] = mapped_column(String(16), nullable=True)
    reporting_period: Mapped[str | None] = mapped_column(String(32), nullable=True)
    normalization_method: Mapped[str | None] = mapped_column(String(64), nullable=True)
    hypothesis_description: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_source_ref: Mapped[str] = mapped_column(String(512), nullable=False)
    evidence_published_at_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    hypothesis_status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING")
    rule_version: Mapped[str] = mapped_column(String(32), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )

    __table_args__ = (
        CheckConstraint("valid_to > valid_from", name="ck_eme_interval"),
        CheckConstraint("expected_sign IN (-1, 0, 1)", name="ck_eme_expected_sign"),
        CheckConstraint(
            "revenue_share_pct IS NULL OR (revenue_share_pct >= 0 AND revenue_share_pct <= 100)",
            name="ck_eme_rev_share",
        ),
        CheckConstraint(
            "exposure_category IN ('REVENUE', 'COST', 'CURRENCY', 'INTEREST_RATE', "
            "'COMMODITY', 'POLICY', 'GEOGRAPHY', 'MARKET_BETA')",
            name="ck_eme_category",
        ),
        CheckConstraint(
            "hypothesis_status IN ('CONFIRMED', 'REFUTED', 'INSUFFICIENT_DATA', 'UNSTABLE', 'PENDING')",
            name="ck_eme_status",
        ),
        Index("ix_eme_entity_factor", "entity_id", "factor_code"),
        Index("ix_eme_status", "hypothesis_status", "exposure_category"),
    )


class MacroRollingExposure(Base):
    __tablename__ = "macro_rolling_exposures"

    exposure_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    hypothesis_id: Mapped[UUID | None] = mapped_column(UuidChar(), nullable=True)
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    factor_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("macro_factor_series.factor_id", ondelete="RESTRICT"), nullable=False
    )
    factor_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    exchange: Mapped[str] = mapped_column(String(16), nullable=False)
    window_sessions: Mapped[int] = mapped_column(Integer, nullable=False)
    as_of_date: Mapped[date] = mapped_column(Date, nullable=False)
    as_of_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    valid_from: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    valid_to: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    sample_size: Mapped[int] = mapped_column(Integer, nullable=False)
    rolling_corr: Mapped[float | None] = mapped_column(Double, nullable=True)
    rolling_corr_60: Mapped[float | None] = mapped_column(Double, nullable=True)
    rolling_corr_252: Mapped[float | None] = mapped_column(Double, nullable=True)
    rolling_beta: Mapped[float | None] = mapped_column(Double, nullable=True)
    beta_std_error: Mapped[float | None] = mapped_column(Double, nullable=True)
    t_statistic: Mapped[float | None] = mapped_column(Double, nullable=True)
    p_value: Mapped[float | None] = mapped_column(Double, nullable=True)
    r_squared: Mapped[float | None] = mapped_column(Double, nullable=True)
    newey_west_se: Mapped[float | None] = mapped_column(Double, nullable=True)
    newey_west_t: Mapped[float | None] = mapped_column(Double, nullable=True)
    newey_west_p: Mapped[float | None] = mapped_column(Double, nullable=True)
    fdr_q_value: Mapped[float | None] = mapped_column(Double, nullable=True)
    structural_break_ok: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    is_significant_5pct: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    exposure_status: Mapped[str] = mapped_column(String(32), nullable=False)
    hypothesis_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    calculation_version: Mapped[str] = mapped_column(String(32), nullable=False)
    computed_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )
    lineage_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    policy_details_json: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    input_window_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)

    __table_args__ = (
        CheckConstraint("valid_to > valid_from", name="ck_macro_exp_interval"),
        CheckConstraint("window_sessions > 0", name="ck_macro_exp_window"),
        CheckConstraint(
            "exposure_status IN ('COMPUTED', 'INSUFFICIENT_HISTORY', 'MISSING_FACTOR_DATA')",
            name="ck_macro_exp_status",
        ),
        Index("ix_macro_exp_entity_asof", "entity_id", "as_of_utc"),
        Index("ix_macro_exp_factor_asof", "factor_id", "as_of_utc"),
    )


class PredictiveValidationRun(Base):
    __tablename__ = "predictive_validation_runs"

    run_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    run_name: Mapped[str] = mapped_column(String(128), nullable=False)
    target_name: Mapped[str] = mapped_column(String(32), nullable=False)
    horizon_days: Mapped[int] = mapped_column(Integer, nullable=False)
    model_family: Mapped[str] = mapped_column(String(32), nullable=False)
    purge_sessions: Mapped[int] = mapped_column(Integer, nullable=False)
    embargo_sessions: Mapped[int] = mapped_column(Integer, nullable=False)
    min_train_events: Mapped[int] = mapped_column(Integer, nullable=False)
    feature_spec_version: Mapped[str] = mapped_column(String(32), nullable=False)
    calculation_version: Mapped[str] = mapped_column(String(32), nullable=False)
    overall_metrics_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    leakage_audit_passed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    leakage_audit_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="COMPLETED")
    created_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )

    __table_args__ = (
        CheckConstraint("purge_sessions >= 30", name="ck_pred_run_purge"),
        CheckConstraint("embargo_sessions >= 30", name="ck_pred_run_embargo"),
        CheckConstraint("model_family IN ('OLS_LINEAR', 'LOGIT_BINARY')", name="ck_pred_run_model"),
        Index("ix_pred_run_target_created", "target_name", "created_at_utc"),
    )


class PredictiveFoldResult(Base):
    __tablename__ = "predictive_fold_results"

    fold_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    run_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("predictive_validation_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    fold_index: Mapped[int] = mapped_column(Integer, nullable=False)
    train_start_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    train_end_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    purge_end_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    test_start_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    test_end_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    n_train_raw: Mapped[int] = mapped_column(Integer, nullable=False)
    n_purged: Mapped[int] = mapped_column(Integer, nullable=False)
    n_train_effective: Mapped[int] = mapped_column(Integer, nullable=False)
    n_test: Mapped[int] = mapped_column(Integer, nullable=False)
    metrics_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    coefficients_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)

    __table_args__ = (
        CheckConstraint(
            "train_start_utc < train_end_utc AND train_end_utc <= purge_end_utc "
            "AND purge_end_utc <= test_start_utc AND test_start_utc < test_end_utc",
            name="ck_pred_fold_chrono",
        ),
        UniqueConstraint("run_id", "fold_index", name="uq_pred_fold_run_idx"),
    )


class PredictivePrediction(Base):
    __tablename__ = "predictive_predictions"

    pred_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    run_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("predictive_validation_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    fold_index: Mapped[int] = mapped_column(Integer, nullable=False)
    event_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("filings.filing_id", ondelete="CASCADE"), nullable=False
    )
    entity_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("entities.entity_id", ondelete="RESTRICT"), nullable=False
    )
    market: Mapped[str] = mapped_column(String(8), nullable=False)
    event_anchor_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    horizon_days: Mapped[int] = mapped_column(Integer, nullable=False)
    y_true: Mapped[float | None] = mapped_column(Double, nullable=True)
    y_pred: Mapped[float] = mapped_column(Double, nullable=False)
    y_prob: Mapped[float | None] = mapped_column(Double, nullable=True)
    features_as_of_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    features_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)

    __table_args__ = (
        CheckConstraint("features_as_of_utc <= event_anchor_utc", name="ck_pred_features_no_leak"),
        UniqueConstraint("run_id", "event_id", "horizon_days", name="uq_pred_event_horizon"),
        Index("ix_pred_run_fold", "run_id", "fold_index"),
    )


class ValidationExperimentRun(Base):
    __tablename__ = "validation_experiment_runs"

    run_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    experiment_code: Mapped[str] = mapped_column(String(32), nullable=False)
    model_type: Mapped[str] = mapped_column(String(32), nullable=False)
    target_name: Mapped[str] = mapped_column(String(32), nullable=False)
    horizon_days: Mapped[int] = mapped_column(Integer, nullable=False)
    embargo_sessions: Mapped[int] = mapped_column(Integer, nullable=False)
    min_train_events: Mapped[int] = mapped_column(Integer, nullable=False)
    feature_spec_version: Mapped[str] = mapped_column(String(32), nullable=False)
    calculation_version: Mapped[str] = mapped_column(String(32), nullable=False)
    feature_names_json: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)
    feature_registry_json: Mapped[list[dict[str, Any]]] = mapped_column(JSON, nullable=False, default=list)
    aggregate_metrics_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    baseline_comparison_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    leakage_audit_passed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    leakage_audit_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    created_at_utc: Mapped[datetime] = mapped_column(
        UtcDateTime(), nullable=False, server_default=func.utc_timestamp(6)
    )

    __table_args__ = (
        CheckConstraint("horizon_days >= 1", name="ck_val_exp_horizon"),
        CheckConstraint("embargo_sessions >= 0", name="ck_val_exp_embargo"),
        CheckConstraint(
            "model_type IN ('ZERO_BASELINE', 'HIST_MEAN_BASELINE', 'RIDGE', 'LOGIT_BINARY')",
            name="ck_val_exp_model_type",
        ),
        Index("ix_val_exp_code_created", "experiment_code", "created_at_utc"),
    )


class ValidationFoldResult(Base):
    __tablename__ = "validation_fold_results"

    fold_id: Mapped[UUID] = mapped_column(UuidChar(), primary_key=True, default=uuid4)
    run_id: Mapped[UUID] = mapped_column(
        UuidChar(), ForeignKey("validation_experiment_runs.run_id", ondelete="CASCADE"), nullable=False
    )
    fold_index: Mapped[int] = mapped_column(Integer, nullable=False)
    train_start_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    train_end_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    purge_cutoff_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    embargo_end_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    test_start_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    test_end_utc: Mapped[datetime] = mapped_column(UtcDateTime(), nullable=False)
    n_train_raw: Mapped[int] = mapped_column(Integer, nullable=False)
    n_purged: Mapped[int] = mapped_column(Integer, nullable=False)
    n_embargoed: Mapped[int] = mapped_column(Integer, nullable=False)
    n_train_effective: Mapped[int] = mapped_column(Integer, nullable=False)
    n_test: Mapped[int] = mapped_column(Integer, nullable=False)
    n_positive: Mapped[int] = mapped_column(Integer, nullable=False)
    n_negative: Mapped[int] = mapped_column(Integer, nullable=False)
    metrics_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    scaler_stats_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    selected_alpha: Mapped[float | None] = mapped_column(Double, nullable=True)
    coefficients_json: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)

    __table_args__ = (
        CheckConstraint(
            "train_start_utc < train_end_utc AND train_end_utc <= test_start_utc AND test_start_utc < test_end_utc",
            name="ck_val_fold_chrono",
        ),
        UniqueConstraint("run_id", "fold_index", name="uq_val_fold_run_idx"),
    )
