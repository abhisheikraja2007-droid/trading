from collections.abc import Sequence
from datetime import date, datetime
from typing import Any, cast
from uuid import UUID

from sqlalchemy import CursorResult, and_, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from pit_research.db.models import (
    CorporateAction,
    DataQualityAudit,
    Entity,
    EntityMetadataHistory,
    Filing,
    OhlcvDaily,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.db.temporal import ensure_utc


def upsert_entity(session: Session, row: dict[str, Any]) -> UUID:
    stmt = (
        pg_insert(Entity)
        .values(**row)
        .on_conflict_do_update(
            constraint="uq_entities_source",
            set_={
                "isin": row.get("isin"),
                "cin": row.get("cin"),
                "cik": row.get("cik"),
                "retrieved_at_utc": row["retrieved_at_utc"],
                "raw_payload_ref": row["raw_payload_ref"],
                "processing_version": row["processing_version"],
            },
        )
        .returning(Entity.entity_id)
    )
    return session.execute(stmt).scalar_one()


def upsert_metadata_interval(session: Session, row: dict[str, Any]) -> UUID:
    stmt = (
        pg_insert(EntityMetadataHistory)
        .values(**row)
        .on_conflict_do_update(
            constraint="uq_entity_meta_src",
            set_={
                "legal_name": row["legal_name"],
                "sector": row.get("sector"),
                "industry": row.get("industry"),
                "listing_status": row["listing_status"],
                "delisted_reason": row.get("delisted_reason"),
                "primary_exchange": row["primary_exchange"],
                "currency": row["currency"],
                "valid_to": row.get("valid_to"),
                "retrieved_at_utc": row["retrieved_at_utc"],
                "raw_payload_ref": row["raw_payload_ref"],
                "processing_version": row["processing_version"],
                "data_quality_status": row.get("data_quality_status", "VERIFIED"),
            },
        )
        .returning(EntityMetadataHistory.id)
    )
    return session.execute(stmt).scalar_one()


def upsert_corporate_actions(session: Session, rows: Sequence[dict[str, Any]]) -> int:
    if not rows:
        return 0
    stmt = pg_insert(CorporateAction).values(list(rows))
    stmt = stmt.on_conflict_do_update(
        constraint="uq_corp_actions_idempotent",
        set_={
            "record_date": stmt.excluded.record_date,
            "pay_date": stmt.excluded.pay_date,
            "effective_at_utc": stmt.excluded.effective_at_utc,
            "announced_at_utc": stmt.excluded.announced_at_utc,
            "ratio_numerator": stmt.excluded.ratio_numerator,
            "ratio_denominator": stmt.excluded.ratio_denominator,
            "cash_amount": stmt.excluded.cash_amount,
            "currency": stmt.excluded.currency,
            "adjustment_methodology": stmt.excluded.adjustment_methodology,
            "retrieved_at_utc": stmt.excluded.retrieved_at_utc,
            "raw_payload_ref": stmt.excluded.raw_payload_ref,
            "processing_version": stmt.excluded.processing_version,
            "data_quality_status": stmt.excluded.data_quality_status,
        },
    )
    result = cast(CursorResult[Any], session.execute(stmt))
    return int(result.rowcount or 0)


def upsert_ohlcv_batch(session: Session, rows: Sequence[dict[str, Any]]) -> int:
    if not rows:
        return 0
    stmt = pg_insert(OhlcvDaily).values(list(rows))
    stmt = stmt.on_conflict_do_update(
        index_elements=["entity_id", "exchange", "trade_ts_utc", "adjustment_methodology"],
        set_={
            "trade_date": stmt.excluded.trade_date,
            "open": stmt.excluded.open,
            "high": stmt.excluded.high,
            "low": stmt.excluded.low,
            "close": stmt.excluded.close,
            "adj_close": stmt.excluded.adj_close,
            "volume": stmt.excluded.volume,
            "is_missing": stmt.excluded.is_missing,
            "source_provider": stmt.excluded.source_provider,
            "source_record_id": stmt.excluded.source_record_id,
            "retrieved_at_utc": stmt.excluded.retrieved_at_utc,
            "raw_payload_ref": stmt.excluded.raw_payload_ref,
            "processing_version": stmt.excluded.processing_version,
            "data_quality_status": stmt.excluded.data_quality_status,
        },
    )
    result = cast(CursorResult[Any], session.execute(stmt))
    return int(result.rowcount or 0)


def upsert_filing(session: Session, row: dict[str, Any]) -> UUID:
    base_stmt = pg_insert(Filing).values(**row)
    stmt = base_stmt.on_conflict_do_update(
        constraint="uq_filings_idempotent",
        set_={
            "headline": base_stmt.excluded.headline,
            "period_end_date": base_stmt.excluded.period_end_date,
            "source_published_at": base_stmt.excluded.source_published_at,
            "source_timezone": base_stmt.excluded.source_timezone,
            "published_at_utc": base_stmt.excluded.published_at_utc,
            "next_exec_session_open_utc": base_stmt.excluded.next_exec_session_open_utc,
            "next_exec_session_date": base_stmt.excluded.next_exec_session_date,
            "source_url": base_stmt.excluded.source_url,
            "retrieved_at_utc": base_stmt.excluded.retrieved_at_utc,
            "raw_payload_ref": base_stmt.excluded.raw_payload_ref,
            "payload_sha256": base_stmt.excluded.payload_sha256,
            "processing_version": base_stmt.excluded.processing_version,
            "data_quality_status": base_stmt.excluded.data_quality_status,
        },
    ).returning(Filing.filing_id)
    return session.execute(stmt).scalar_one()


def record_dq_audits(session: Session, rows: Sequence[dict[str, Any]]) -> None:
    if not rows:
        return
    session.execute(pg_insert(DataQualityAudit).values(list(rows)))


def resolve_identifier_as_of(
    session: Session,
    exchange: str,
    id_type: str,
    id_value: str,
    query_ts_utc: datetime,
) -> SecurityIdentifier | None:
    q = ensure_utc(query_ts_utc)
    stmt = select(SecurityIdentifier).where(
        and_(
            SecurityIdentifier.exchange == exchange,
            SecurityIdentifier.id_type == id_type,
            SecurityIdentifier.id_value == id_value,
            SecurityIdentifier.valid_from <= q,
            or_(SecurityIdentifier.valid_to.is_(None), q < SecurityIdentifier.valid_to),
        )
    )
    return session.execute(stmt).scalar_one_or_none()


def get_entity_metadata_as_of(
    session: Session,
    entity_id: UUID,
    query_ts_utc: datetime,
) -> EntityMetadataHistory | None:
    q = ensure_utc(query_ts_utc)
    stmt = select(EntityMetadataHistory).where(
        and_(
            EntityMetadataHistory.entity_id == entity_id,
            EntityMetadataHistory.valid_from <= q,
            or_(EntityMetadataHistory.valid_to.is_(None), q < EntityMetadataHistory.valid_to),
        )
    )
    return session.execute(stmt).scalar_one_or_none()


def get_universe_members_as_of(
    session: Session,
    universe_name: str,
    query_ts_utc: datetime,
    market: str | None = None,
) -> list[UniverseMembership]:
    q = ensure_utc(query_ts_utc)
    conditions = [
        UniverseMembership.universe_name == universe_name,
        UniverseMembership.valid_from <= q,
        or_(UniverseMembership.valid_to.is_(None), q < UniverseMembership.valid_to),
    ]
    if market is not None:
        conditions.append(UniverseMembership.market == market)
    stmt = select(UniverseMembership).where(and_(*conditions))
    return list(session.execute(stmt).scalars().all())


def get_ohlcv_series(
    session: Session,
    entity_id: UUID,
    exchange: str,
    start_date: date,
    end_date: date,
    adjustment_methodology: str = "SPLIT_AND_DIVIDEND_TOTAL_RETURN",
) -> list[OhlcvDaily]:
    stmt = (
        select(OhlcvDaily)
        .where(
            and_(
                OhlcvDaily.entity_id == entity_id,
                OhlcvDaily.exchange == exchange,
                OhlcvDaily.adjustment_methodology == adjustment_methodology,
                OhlcvDaily.trade_date >= start_date,
                OhlcvDaily.trade_date <= end_date,
            )
        )
        .order_by(OhlcvDaily.trade_date.asc())
    )
    return list(session.execute(stmt).scalars().all())
