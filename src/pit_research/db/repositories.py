from collections.abc import Sequence
from datetime import date, datetime
from typing import Any, cast
from uuid import UUID, uuid4

from sqlalchemy import CursorResult, and_, or_, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.db.models import (
    CorporateAction,
    DataQualityAudit,
    Entity,
    EntityMetadataHistory,
    EodPrice,
    Filing,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.db.temporal import ensure_utc


def upsert_entity(session: Session, row: dict[str, Any]) -> UUID:
    payload = {"entity_id": row.get("entity_id") or uuid4(), **row}
    base_stmt = mysql_insert(Entity).values(**payload)
    stmt = base_stmt.on_duplicate_key_update(
        legal_name=base_stmt.inserted.legal_name,
        country=base_stmt.inserted.country,
        sector=base_stmt.inserted.sector,
        status=base_stmt.inserted.status,
        updated_at=base_stmt.inserted.updated_at,
        isin=base_stmt.inserted.isin,
        cin=base_stmt.inserted.cin,
        cik=base_stmt.inserted.cik,
        retrieved_at_utc=base_stmt.inserted.retrieved_at_utc,
        raw_payload_ref=base_stmt.inserted.raw_payload_ref,
        processing_version=base_stmt.inserted.processing_version,
    )
    session.execute(stmt)
    return session.execute(
        select(Entity.entity_id).where(
            and_(
                Entity.source_provider == payload["source_provider"],
                Entity.source_record_id == payload["source_record_id"],
            )
        )
    ).scalar_one()


def upsert_metadata_interval(session: Session, row: dict[str, Any]) -> UUID:
    payload = {"id": row.get("id") or uuid4(), **row}
    base_stmt = mysql_insert(EntityMetadataHistory).values(**payload)
    stmt = base_stmt.on_duplicate_key_update(
        legal_name=base_stmt.inserted.legal_name,
        sector=base_stmt.inserted.sector,
        industry=base_stmt.inserted.industry,
        listing_status=base_stmt.inserted.listing_status,
        delisted_reason=base_stmt.inserted.delisted_reason,
        primary_exchange=base_stmt.inserted.primary_exchange,
        currency=base_stmt.inserted.currency,
        valid_to=base_stmt.inserted.valid_to,
        retrieved_at_utc=base_stmt.inserted.retrieved_at_utc,
        raw_payload_ref=base_stmt.inserted.raw_payload_ref,
        processing_version=base_stmt.inserted.processing_version,
        data_quality_status=base_stmt.inserted.data_quality_status,
    )
    session.execute(stmt)
    return session.execute(
        select(EntityMetadataHistory.id).where(
            and_(
                EntityMetadataHistory.entity_id == payload["entity_id"],
                EntityMetadataHistory.valid_from == ensure_utc(payload["valid_from"]),
                EntityMetadataHistory.source_provider == payload["source_provider"],
                EntityMetadataHistory.source_record_id == payload["source_record_id"],
            )
        )
    ).scalar_one()


def upsert_corporate_actions(session: Session, rows: Sequence[dict[str, Any]]) -> int:
    if not rows:
        return 0
    total = 0
    for offset in range(0, len(rows), 500):
        chunk = [
            {
                "action_id": r.get("action_id") or uuid4(),
                "metadata_json": r.get("metadata_json", {}),
                **r,
            }
            for r in rows[offset : offset + 500]
        ]
        base_stmt = mysql_insert(CorporateAction).values(chunk)
        stmt = base_stmt.on_duplicate_key_update(
            record_date=base_stmt.inserted.record_date,
            pay_date=base_stmt.inserted.pay_date,
            announced_at=base_stmt.inserted.announced_at,
            effective_at=base_stmt.inserted.effective_at,
            split_ratio=base_stmt.inserted.split_ratio,
            ratio_numerator=base_stmt.inserted.ratio_numerator,
            ratio_denominator=base_stmt.inserted.ratio_denominator,
            cash_amount=base_stmt.inserted.cash_amount,
            currency=base_stmt.inserted.currency,
            previous_entity_id=base_stmt.inserted.previous_entity_id,
            successor_entity_id=base_stmt.inserted.successor_entity_id,
            adjustment_methodology=base_stmt.inserted.adjustment_methodology,
            retrieved_at_utc=base_stmt.inserted.retrieved_at_utc,
            raw_payload_ref=base_stmt.inserted.raw_payload_ref,
            processing_version=base_stmt.inserted.processing_version,
            data_quality_status=base_stmt.inserted.data_quality_status,
            metadata=base_stmt.inserted["metadata"],
        )
        result = cast(CursorResult[Any], session.execute(stmt))
        total += int(result.rowcount or 0)
    return total


def upsert_ohlcv_batch(session: Session, rows: Sequence[dict[str, Any]]) -> int:
    if not rows:
        return 0
    total = 0
    for offset in range(0, len(rows), 500):
        chunk = list(rows[offset : offset + 500])
        base_stmt = mysql_insert(EodPrice).values(chunk)
        stmt = base_stmt.on_duplicate_key_update(
            trade_date=base_stmt.inserted.trade_date,
            open=base_stmt.inserted.open,
            high=base_stmt.inserted.high,
            low=base_stmt.inserted.low,
            close=base_stmt.inserted.close,
            adjusted_close=base_stmt.inserted.adjusted_close,
            split_factor=base_stmt.inserted.split_factor,
            face_value=base_stmt.inserted.face_value,
            volume=base_stmt.inserted.volume,
            is_missing=base_stmt.inserted.is_missing,
            source_provider=base_stmt.inserted.source_provider,
            source_record_id=base_stmt.inserted.source_record_id,
            retrieved_at=base_stmt.inserted.retrieved_at,
            raw_payload_ref=base_stmt.inserted.raw_payload_ref,
            processing_version=base_stmt.inserted.processing_version,
            data_quality_status=base_stmt.inserted.data_quality_status,
        )
        result = cast(CursorResult[Any], session.execute(stmt))
        total += int(result.rowcount or 0)
    return total


def upsert_filing(session: Session, row: dict[str, Any]) -> UUID:
    payload = {"filing_id": row.get("filing_id") or uuid4(), **row}
    base_stmt = mysql_insert(Filing).values(**payload)
    stmt = base_stmt.on_duplicate_key_update(
        accession_number=base_stmt.inserted.accession_number,
        headline=base_stmt.inserted.headline,
        reporting_period_end=base_stmt.inserted.reporting_period_end,
        source_published_at=base_stmt.inserted.source_published_at,
        source_timezone=base_stmt.inserted.source_timezone,
        published_at_utc=base_stmt.inserted.published_at_utc,
        next_exec_session_open_utc=base_stmt.inserted.next_exec_session_open_utc,
        next_exec_session_date=base_stmt.inserted.next_exec_session_date,
        calendar_version=base_stmt.inserted.calendar_version,
        calendar_session_id=base_stmt.inserted.calendar_session_id,
        source_url=base_stmt.inserted.source_url,
        retrieved_at=base_stmt.inserted.retrieved_at,
        raw_payload_reference=base_stmt.inserted.raw_payload_reference,
        payload_sha256=base_stmt.inserted.payload_sha256,
        processing_version=base_stmt.inserted.processing_version,
        ingestion_status=base_stmt.inserted.ingestion_status,
    )
    session.execute(stmt)
    return session.execute(
        select(Filing.filing_id).where(
            and_(
                Filing.source_provider == payload["source_provider"],
                Filing.source_record_id == payload["source_record_id"],
            )
        )
    ).scalar_one()


def record_dq_audits(session: Session, rows: Sequence[dict[str, Any]]) -> None:
    if not rows:
        return
    payload = [{"audit_id": r.get("audit_id") or uuid4(), **r} for r in rows]
    session.execute(mysql_insert(DataQualityAudit).values(payload))


def resolve_identifier_as_of(
    session: Session,
    exchange: str,
    id_value: str,
    query_ts_utc: datetime,
    id_type: str = "TICKER",
) -> SecurityIdentifier | None:
    q = ensure_utc(query_ts_utc)
    if id_type == "ISIN":
        col_filter = SecurityIdentifier.isin == id_value
    elif id_type == "CIK":
        col_filter = SecurityIdentifier.cik == id_value
    else:
        col_filter = SecurityIdentifier.ticker == id_value
    stmt = select(SecurityIdentifier).where(
        and_(
            SecurityIdentifier.exchange == exchange,
            col_filter,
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
    adjustment_method: str = "SPLIT_AND_DIVIDEND_TOTAL_RETURN",
) -> list[EodPrice]:
    stmt = (
        select(EodPrice)
        .where(
            and_(
                EodPrice.entity_id == entity_id,
                EodPrice.exchange == exchange,
                EodPrice.adjustment_method == adjustment_method,
                EodPrice.trade_date >= start_date,
                EodPrice.trade_date <= end_date,
            )
        )
        .order_by(EodPrice.trade_date.asc())
    )
    return list(session.execute(stmt).scalars().all())
