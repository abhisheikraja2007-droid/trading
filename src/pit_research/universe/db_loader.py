import csv
import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.orm import Session

from pit_research.db.models import (
    CorporateAction,
    Entity,
    EntityMetadataHistory,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.universe.definitions import (
    EntityRecordSpec,
    UniverseBundle,
    UniverseValidationReport,
)


def _check_overlaps(intervals: list[tuple[datetime, datetime | None]]) -> int:
    ordered = sorted(intervals, key=lambda x: x[0])
    overlaps = 0
    for idx in range(len(ordered) - 1):
        _, cur_end = ordered[idx]
        next_start, _ = ordered[idx + 1]
        if cur_end is None or cur_end > next_start:
            overlaps += 1
    return overlaps


def validate_bundle(bundle: UniverseBundle) -> UniverseValidationReport:
    failures: list[str] = []
    eids = [e.entity_id for e in bundle.entities]
    dup_entities = len(eids) - len(set(eids))
    if len(bundle.entities) != 48:
        failures.append(f"Expected 48 entities, got {len(bundle.entities)}")
    if dup_entities > 0:
        failures.append(f"Found {dup_entities} duplicate entity_id records")

    active_in = [e for e in bundle.entities if e.cohort == "ACTIVE_IN"]
    active_us = [e for e in bundle.entities if e.cohort == "ACTIVE_US"]
    distressed = [e for e in bundle.entities if e.cohort == "DISTRESSED_DELISTED"]

    if len(active_in) != 20:
        failures.append(f"Expected 20 ACTIVE_IN entities, got {len(active_in)}")
    if len(active_us) != 20:
        failures.append(f"Expected 20 ACTIVE_US entities, got {len(active_us)}")
    if len(distressed) != 8:
        failures.append(f"Expected 8 DISTRESSED_DELISTED entities, got {len(distressed)}")

    meta_overlaps = 0
    meta_by_ent: dict[UUID, list[tuple[datetime, datetime | None]]] = {}
    for m in bundle.metadata_history:
        meta_by_ent.setdefault(m.entity_id, []).append((m.valid_from, m.valid_to))
    for ivs in meta_by_ent.values():
        meta_overlaps += _check_overlaps(ivs)
    if meta_overlaps > 0:
        failures.append(f"Detected {meta_overlaps} overlapping metadata intervals")

    id_overlaps = 0
    by_ent_exch: dict[tuple[UUID, str], list[tuple[datetime, datetime | None]]] = {}
    by_tkr_exch: dict[tuple[str, str], list[tuple[datetime, datetime | None]]] = {}
    for i in bundle.identifiers:
        by_ent_exch.setdefault((i.entity_id, i.exchange), []).append((i.valid_from, i.valid_to))
        if i.ticker:
            by_tkr_exch.setdefault((i.ticker, i.exchange), []).append((i.valid_from, i.valid_to))
    for ivs in by_ent_exch.values():
        id_overlaps += _check_overlaps(ivs)
    for ivs in by_tkr_exch.values():
        id_overlaps += _check_overlaps(ivs)
    if id_overlaps > 0:
        failures.append(f"Detected {id_overlaps} overlapping identifier intervals")

    us_entities = [e for e in bundle.entities if e.primary_country == "US"]
    us_with_cik = sum(1 for e in us_entities if e.cik)
    if us_with_cik != len(us_entities):
        failures.append(f"Incomplete US SEC CIK coverage: {us_with_cik}/{len(us_entities)}")

    in_entities = [e for e in bundle.entities if e.primary_country == "IN"]
    in_with_isin = sum(1 for e in in_entities if e.isin)
    us_with_isin = sum(1 for e in us_entities if e.isin)

    return UniverseValidationReport(
        universe_name=bundle.universe_name,
        total_entities=len(bundle.entities),
        active_in_count=len(active_in),
        active_us_count=len(active_us),
        distressed_delisted_count=len(distressed),
        duplicate_entities=dup_entities,
        overlapping_identifier_intervals=id_overlaps,
        overlapping_metadata_intervals=meta_overlaps,
        us_sec_cik_coverage=f"{us_with_cik}/{len(us_entities)}",
        in_isin_coverage=f"{in_with_isin}/{len(in_entities)}",
        us_isin_coverage=f"{us_with_isin}/{len(us_entities)}",
        corporate_action_count=len(bundle.corporate_actions),
        passed=len(failures) == 0,
        failures=failures,
    )


def _resolve_db_entity_id(session: Session, e: EntityRecordSpec) -> UUID:
    if e.cik:
        found = session.execute(select(Entity.entity_id).where(Entity.cik == e.cik)).scalar_one_or_none()
        if found is not None:
            return found
    found = session.execute(
        select(Entity.entity_id).where(
            Entity.source_provider == e.source_provider,
            Entity.source_record_id == e.source_record_id,
        )
    ).scalar_one_or_none()
    if found is not None:
        return found
    if e.isin:
        found_isin = session.execute(select(Entity.entity_id).where(Entity.isin == e.isin)).scalars().first()
        if found_isin is not None:
            return found_isin
    if e.ticker and e.exchange:
        found_ident = (
            session.execute(
                select(SecurityIdentifier.entity_id)
                .where(
                    SecurityIdentifier.ticker == e.ticker,
                    SecurityIdentifier.exchange == e.exchange,
                )
                .order_by(SecurityIdentifier.valid_to.is_(None).desc(), SecurityIdentifier.valid_from.desc())
            )
            .scalars()
            .first()
        )
        if found_ident is not None:
            return found_ident
    return e.entity_id


def load_universe_bundle(
    session: Session,
    bundle: UniverseBundle,
    processing_version: str = "0.1.0",
) -> dict[str, int]:
    now_utc = datetime.now(UTC)

    id_remap: dict[UUID, UUID] = {}
    for e in bundle.entities:
        resolved = _resolve_db_entity_id(session, e)
        id_remap[e.entity_id] = resolved
    target_eids = sorted(set(id_remap.values()), key=str)

    ent_payload = [
        {
            "entity_id": id_remap[e.entity_id],
            "entity_type": e.entity_type,
            "primary_country": e.primary_country,
            "legal_name": e.legal_name,
            "country": e.primary_country,
            "sector": e.sector,
            "status": e.status,
            "cik": e.cik,
            "isin": e.isin,
            "cin": None,
            "created_at_utc": now_utc,
            "updated_at": now_utc,
            "source_provider": e.source_provider,
            "source_record_id": e.source_record_id,
            "retrieved_at_utc": e.verified_at_utc,
            "raw_payload_ref": e.raw_payload_ref,
            "processing_version": processing_version,
        }
        for e in bundle.entities
    ]
    ent_stmt = mysql_insert(Entity).values(ent_payload)
    session.execute(
        ent_stmt.on_duplicate_key_update(
            legal_name=ent_stmt.inserted.legal_name,
            sector=ent_stmt.inserted.sector,
            status=ent_stmt.inserted.status,
            updated_at=ent_stmt.inserted.updated_at,
            isin=ent_stmt.inserted.isin,
            cik=ent_stmt.inserted.cik,
            retrieved_at_utc=ent_stmt.inserted.retrieved_at_utc,
            raw_payload_ref=ent_stmt.inserted.raw_payload_ref,
            processing_version=ent_stmt.inserted.processing_version,
        )
    )

    if target_eids:
        session.execute(delete(EntityMetadataHistory).where(EntityMetadataHistory.entity_id.in_(target_eids)))
        session.execute(delete(SecurityIdentifier).where(SecurityIdentifier.entity_id.in_(target_eids)))

    meta_payload = [
        {
            "id": m.id,
            "entity_id": id_remap[m.entity_id],
            "legal_name": m.legal_name,
            "sector": m.sector,
            "industry": m.industry,
            "listing_status": m.listing_status,
            "delisted_reason": m.delisted_reason,
            "primary_exchange": m.primary_exchange,
            "currency": m.currency,
            "valid_from": m.valid_from,
            "valid_to": m.valid_to,
            "source_provider": m.source_provider,
            "source_record_id": m.source_record_id,
            "source_published_at": m.source_published_at,
            "source_timezone": m.source_timezone,
            "retrieved_at_utc": now_utc,
            "raw_payload_ref": m.raw_payload_ref,
            "processing_version": processing_version,
            "data_quality_status": "VERIFIED",
        }
        for m in bundle.metadata_history
    ]
    meta_stmt = mysql_insert(EntityMetadataHistory).values(meta_payload)
    session.execute(
        meta_stmt.on_duplicate_key_update(
            legal_name=meta_stmt.inserted.legal_name,
            listing_status=meta_stmt.inserted.listing_status,
            valid_to=meta_stmt.inserted.valid_to,
            raw_payload_ref=meta_stmt.inserted.raw_payload_ref,
            retrieved_at_utc=meta_stmt.inserted.retrieved_at_utc,
            processing_version=meta_stmt.inserted.processing_version,
        )
    )

    id_payload = [
        {
            "identifier_id": i.identifier_id,
            "entity_id": id_remap[i.entity_id],
            "isin": i.isin,
            "ticker": i.ticker,
            "cik": i.cik,
            "exchange": i.exchange,
            "valid_from": i.valid_from,
            "valid_to": i.valid_to,
            "created_at": now_utc,
            "source_provider": i.source_provider,
            "source_record_id": i.source_record_id,
            "raw_payload_ref": i.raw_payload_ref,
            "processing_version": processing_version,
            "data_quality_status": "VERIFIED",
        }
        for i in bundle.identifiers
    ]
    id_stmt = mysql_insert(SecurityIdentifier).values(id_payload)
    session.execute(
        id_stmt.on_duplicate_key_update(
            isin=id_stmt.inserted.isin,
            ticker=id_stmt.inserted.ticker,
            cik=id_stmt.inserted.cik,
            valid_to=id_stmt.inserted.valid_to,
            raw_payload_ref=id_stmt.inserted.raw_payload_ref,
            processing_version=id_stmt.inserted.processing_version,
        )
    )

    mem_payload = [
        {
            "id": mem.id,
            "universe_name": mem.universe_name,
            "entity_id": id_remap[mem.entity_id],
            "market": mem.market,
            "membership_status": mem.membership_status,
            "membership_basis": mem.membership_basis,
            "reason": mem.reason,
            "valid_from": mem.valid_from,
            "valid_to": mem.valid_to,
            "source_provider": mem.source_provider,
            "source_record_id": mem.source_record_id,
            "retrieved_at_utc": now_utc,
            "raw_payload_ref": mem.raw_payload_ref,
            "processing_version": processing_version,
        }
        for mem in bundle.memberships
    ]
    if target_eids:
        session.execute(
            delete(UniverseMembership).where(
                UniverseMembership.universe_name == bundle.universe_name,
                UniverseMembership.entity_id.notin_(target_eids),
            )
        )
    mem_stmt = mysql_insert(UniverseMembership).values(mem_payload)
    session.execute(
        mem_stmt.on_duplicate_key_update(
            membership_status=mem_stmt.inserted.membership_status,
            membership_basis=mem_stmt.inserted.membership_basis,
            reason=mem_stmt.inserted.reason,
            valid_to=mem_stmt.inserted.valid_to,
            raw_payload_ref=mem_stmt.inserted.raw_payload_ref,
            retrieved_at_utc=mem_stmt.inserted.retrieved_at_utc,
            processing_version=mem_stmt.inserted.processing_version,
        )
    )

    if bundle.corporate_actions:
        ca_payload = [
            {
                "action_id": ca.action_id,
                "entity_id": id_remap[ca.entity_id],
                "action_type": ca.action_type,
                "ex_date": ca.ex_date,
                "announced_at": ca.announced_at,
                "effective_at": ca.effective_at,
                "source_published_at": ca.source_published_at,
                "split_ratio": ca.split_ratio,
                "previous_entity_id": id_remap[ca.previous_entity_id] if ca.previous_entity_id else None,
                "successor_entity_id": id_remap[ca.successor_entity_id] if ca.successor_entity_id else None,
                "adjustment_methodology": ca.adjustment_methodology,
                "source_provider": ca.source_provider,
                "source_record_id": ca.source_record_id,
                "source_timezone": ca.source_timezone,
                "retrieved_at_utc": now_utc,
                "raw_payload_ref": ca.raw_payload_ref,
                "processing_version": processing_version,
                "data_quality_status": "VERIFIED",
                "metadata_json": ca.metadata_json,
            }
            for ca in bundle.corporate_actions
        ]
        ca_stmt = mysql_insert(CorporateAction).values(ca_payload)
        session.execute(
            ca_stmt.on_duplicate_key_update(
                announced_at=ca_stmt.inserted.announced_at,
                effective_at=ca_stmt.inserted.effective_at,
                successor_entity_id=ca_stmt.inserted.successor_entity_id,
                metadata=ca_stmt.inserted["metadata"],
                raw_payload_ref=ca_stmt.inserted.raw_payload_ref,
                retrieved_at_utc=ca_stmt.inserted.retrieved_at_utc,
                processing_version=ca_stmt.inserted.processing_version,
            )
        )

    return {
        "entities": len(ent_payload),
        "metadata_intervals": len(meta_payload),
        "identifiers": len(id_payload),
        "memberships": len(mem_payload),
        "corporate_actions": len(bundle.corporate_actions),
    }


def validate_universe_in_db(session: Session, universe_name: str) -> UniverseValidationReport:
    failures: list[str] = []
    mem_rows = (
        session.execute(select(UniverseMembership).where(UniverseMembership.universe_name == universe_name))
        .scalars()
        .all()
    )
    distinct_eids = sorted({m.entity_id for m in mem_rows}, key=str)
    entities = (
        session.execute(select(Entity).where(Entity.entity_id.in_(distinct_eids))).scalars().all()
        if distinct_eids
        else []
    )

    active_in = [e for e in entities if e.primary_country == "IN" and e.status == "ACTIVE"]
    active_us = [e for e in entities if e.primary_country == "US" and e.status == "ACTIVE"]
    distressed = [e for e in entities if e.status != "ACTIVE"]

    if len(distinct_eids) != 48:
        failures.append(f"DB entity count in {universe_name} is {len(distinct_eids)}, expected 48")
    if len(active_in) != 20:
        failures.append(f"DB active IN count is {len(active_in)}, expected 20")
    if len(active_us) != 20:
        failures.append(f"DB active US count is {len(active_us)}, expected 20")
    if len(distressed) != 8:
        failures.append(f"DB distressed/delisted count is {len(distressed)}, expected 8")

    yesbank = next((e for e in entities if "YES BANK" in e.legal_name.upper()), None)
    if yesbank is None or yesbank.status == "DELISTED":
        failures.append("Yes Bank missing or erroneously marked DELISTED")

    meta_rows = (
        session.execute(select(EntityMetadataHistory).where(EntityMetadataHistory.entity_id.in_(distinct_eids)))
        .scalars()
        .all()
        if distinct_eids
        else []
    )
    meta_by_ent: dict[UUID, list[tuple[datetime, datetime | None]]] = {}
    for m in meta_rows:
        meta_by_ent.setdefault(m.entity_id, []).append((m.valid_from, m.valid_to))
    meta_overlaps = sum(_check_overlaps(ivs) for ivs in meta_by_ent.values())
    if meta_overlaps > 0:
        failures.append(f"DB detected {meta_overlaps} overlapping metadata intervals")

    ident_rows = (
        session.execute(select(SecurityIdentifier).where(SecurityIdentifier.entity_id.in_(distinct_eids)))
        .scalars()
        .all()
        if distinct_eids
        else []
    )
    by_ent_exch: dict[tuple[UUID, str], list[tuple[datetime, datetime | None]]] = {}
    by_tkr_exch: dict[tuple[str, str], list[tuple[datetime, datetime | None]]] = {}
    for i in ident_rows:
        by_ent_exch.setdefault((i.entity_id, i.exchange), []).append((i.valid_from, i.valid_to))
        if i.ticker:
            by_tkr_exch.setdefault((i.ticker, i.exchange), []).append((i.valid_from, i.valid_to))
    id_overlaps = sum(_check_overlaps(ivs) for ivs in by_ent_exch.values()) + sum(
        _check_overlaps(ivs) for ivs in by_tkr_exch.values()
    )
    if id_overlaps > 0:
        failures.append(f"DB detected {id_overlaps} overlapping identifier intervals")

    us_entities = [e for e in entities if e.primary_country == "US"]
    us_cik = sum(1 for e in us_entities if e.cik)
    if us_cik != len(us_entities):
        failures.append(f"DB US SEC CIK coverage incomplete: {us_cik}/{len(us_entities)}")

    in_entities = [e for e in entities if e.primary_country == "IN"]
    in_isin = sum(1 for e in in_entities if e.isin)
    us_isin = sum(1 for e in us_entities if e.isin)

    ca_rows = (
        session.execute(select(CorporateAction).where(CorporateAction.entity_id.in_(distinct_eids))).scalars().all()
        if distinct_eids
        else []
    )
    if len(ca_rows) < 8:
        failures.append(f"Expected >= 8 corporate actions for distressed cohort, found {len(ca_rows)}")

    return UniverseValidationReport(
        universe_name=universe_name,
        total_entities=len(distinct_eids),
        active_in_count=len(active_in),
        active_us_count=len(active_us),
        distressed_delisted_count=len(distressed),
        duplicate_entities=0,
        overlapping_identifier_intervals=id_overlaps,
        overlapping_metadata_intervals=meta_overlaps,
        us_sec_cik_coverage=f"{us_cik}/{len(us_entities)}",
        in_isin_coverage=f"{in_isin}/{len(in_entities)}",
        us_isin_coverage=f"{us_isin}/{len(us_entities)}",
        corporate_action_count=len(ca_rows),
        passed=len(failures) == 0,
        failures=failures,
    )


def generate_universe_reports(
    bundle: UniverseBundle,
    db_report: UniverseValidationReport,
    out_dir: Path,
    execution_log: list[str],
) -> dict[str, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)

    inv_path = out_dir / "universe_inventory.csv"
    with inv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "entity_id",
                "cohort",
                "country",
                "ticker",
                "exchange",
                "legal_name",
                "status",
                "cik",
                "isin",
                "listing_date",
                "sector",
                "sectoral_benchmark",
                "source_provider",
                "verified_at_utc",
            ]
        )
        for e in bundle.entities:
            writer.writerow(
                [
                    str(e.entity_id),
                    e.cohort,
                    e.primary_country,
                    e.ticker,
                    e.exchange,
                    e.legal_name,
                    e.status,
                    e.cik or "",
                    e.isin or "",
                    e.listing_date.isoformat() if e.listing_date else "",
                    e.sector or "",
                    e.sectoral_benchmark or "",
                    e.source_provider,
                    e.verified_at_utc.isoformat(),
                ]
            )

    miss_path = out_dir / "missing_identifiers.json"
    miss_path.write_text(
        json.dumps([m.model_dump(mode="json") for m in bundle.missing_identifiers], indent=2),
        encoding="utf-8",
    )

    temp_path = out_dir / "temporal_integrity.json"
    temp_path.write_text(db_report.model_dump_json(indent=2), encoding="utf-8")

    ca_path = out_dir / "corporate_action_coverage.json"
    ca_path.write_text(
        json.dumps([c.model_dump(mode="json") for c in bundle.corporate_actions], indent=2),
        encoding="utf-8",
    )

    log_path = out_dir / "seed_execution.log"
    log_path.write_text("\n".join(execution_log) + "\n", encoding="utf-8")

    return {
        "inventory_csv": inv_path,
        "missing_identifiers": miss_path,
        "temporal_integrity": temp_path,
        "corporate_action_coverage": ca_path,
        "execution_log": log_path,
    }
