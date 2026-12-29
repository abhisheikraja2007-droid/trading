import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from pit_research.db.models import (
    CorporateAction,
    DataQualityAudit,
    Entity,
    EodPrice,
    ExchangeCalendar,
    Filing,
    IngestionCheckpoint,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.ingestion.base import IngestedFiling, IngestedOhlcvBar
from pit_research.ingestion.contracts import VALID_FAILURE_REASONS, IngestionIssue, IngestionMetrics


class DQCheckOutcome(BaseModel):
    domain: str
    check_name: str
    severity: str
    status: str
    entity_id: UUID | None = None
    exchange: str | None = None
    source_provider: str | None = None
    details: dict[str, Any] = Field(default_factory=dict)


class DQReport(BaseModel):
    run_id: UUID
    checked_at_utc: datetime
    passed: int
    failed: int
    blocked: int
    outcomes: list[DQCheckOutcome]


class DataQualityVerifier:
    def verify_filings_in_memory(self, filings: Sequence[IngestedFiling]) -> list[DQCheckOutcome]:
        outcomes: list[DQCheckOutcome] = []
        for f in filings:
            if f.next_exec_session_open_utc < f.published_at_utc:
                outcomes.append(
                    DQCheckOutcome(
                        domain="FILINGS",
                        check_name="no_lookahead_execution_session",
                        severity="CRITICAL",
                        status="FAIL",
                        entity_id=f.entity_id,
                        exchange=f.exchange,
                        source_provider=f.source_provider,
                        details={
                            "source_record_id": f.source_record_id,
                            "published_at_utc": f.published_at_utc.isoformat(),
                            "next_exec_session_open_utc": f.next_exec_session_open_utc.isoformat(),
                        },
                    )
                )
            elif (
                f.filing_type in ("10-K", "10-Q")
                and f.reporting_period_end is not None
                and f.published_at_utc.date() == f.reporting_period_end
            ):
                outcomes.append(
                    DQCheckOutcome(
                        domain="FILINGS",
                        check_name="period_end_vs_publication_separation",
                        severity="WARNING",
                        status="FAIL",
                        entity_id=f.entity_id,
                        exchange=f.exchange,
                        source_provider=f.source_provider,
                        details={
                            "source_record_id": f.source_record_id,
                            "reason": (
                                "published_at_utc matches period_end_date; "
                                "verify non-fabricated availability timestamp."
                            ),
                        },
                    )
                )
        if not outcomes:
            outcomes.append(
                DQCheckOutcome(
                    domain="FILINGS",
                    check_name="no_lookahead_execution_session",
                    severity="INFO",
                    status="PASS",
                    details={"checked_count": len(filings)},
                )
            )
        return outcomes

    def verify_ohlcv_in_memory(self, bars: Sequence[IngestedOhlcvBar]) -> list[DQCheckOutcome]:
        outcomes: list[DQCheckOutcome] = []
        missing_count = 0
        invalid_ohlc = 0
        for b in bars:
            if b.is_missing:
                missing_count += 1
                continue
            if (
                (b.low is not None and b.high is not None and b.low > b.high)
                or (b.close is not None and b.close <= 0)
                or (b.volume is not None and b.volume < 0)
            ):
                invalid_ohlc += 1

        if invalid_ohlc > 0:
            outcomes.append(
                DQCheckOutcome(
                    domain="PRICES",
                    check_name="ohlc_bounds_and_positivity",
                    severity="ERROR",
                    status="FAIL",
                    details={"invalid_bar_count": invalid_ohlc, "total_bars": len(bars)},
                )
            )
        else:
            outcomes.append(
                DQCheckOutcome(
                    domain="PRICES",
                    check_name="ohlc_bounds_and_positivity",
                    severity="INFO",
                    status="PASS",
                    details={"checked_bars": len(bars)},
                )
            )

        if missing_count > 0:
            outcomes.append(
                DQCheckOutcome(
                    domain="PRICES",
                    check_name="missing_trading_session_bars",
                    severity="WARNING",
                    status="FAIL",
                    details={"missing_bar_count": missing_count},
                )
            )
        else:
            outcomes.append(
                DQCheckOutcome(
                    domain="PRICES",
                    check_name="missing_trading_session_bars",
                    severity="INFO",
                    status="PASS",
                    details={"missing_bar_count": 0},
                )
            )
        return outcomes

    def run_db_verification(self, session: Session, persist: bool = True) -> DQReport:
        run_id = uuid4()
        checked_at = datetime.now(UTC)
        outcomes: list[DQCheckOutcome] = []

        bad_filings = (
            session.execute(select(Filing).where(Filing.next_exec_session_open_utc < Filing.published_at_utc))
            .scalars()
            .all()
        )
        if bad_filings:
            for f in bad_filings:
                outcomes.append(
                    DQCheckOutcome(
                        domain="FILINGS",
                        check_name="db_filings_no_lookahead",
                        severity="CRITICAL",
                        status="FAIL",
                        entity_id=f.entity_id,
                        exchange=f.exchange,
                        source_provider=f.source_provider,
                        details={"filing_id": str(f.filing_id)},
                    )
                )
        else:
            outcomes.append(
                DQCheckOutcome(
                    domain="FILINGS",
                    check_name="db_filings_no_lookahead",
                    severity="INFO",
                    status="PASS",
                )
            )

        missing_bars = session.execute(select(EodPrice).where(EodPrice.is_missing.is_(True))).scalars().all()
        outcomes.append(
            DQCheckOutcome(
                domain="PRICES",
                check_name="db_missing_ohlcv_audit",
                severity="WARNING" if missing_bars else "INFO",
                status="FAIL" if missing_bars else "PASS",
                details={"missing_bars_count": len(missing_bars)},
            )
        )

        session_count = len(session.execute(select(ExchangeCalendar)).scalars().all())
        outcomes.append(
            DQCheckOutcome(
                domain="CALENDAR",
                check_name="db_exchange_sessions_populated",
                severity="INFO" if session_count > 0 else "WARNING",
                status="PASS" if session_count > 0 else "FAIL",
                details={"session_rows": session_count},
            )
        )

        orphan_ohlcv = (
            session.execute(
                select(EodPrice.entity_id)
                .outerjoin(Entity, EodPrice.entity_id == Entity.entity_id)
                .where(Entity.entity_id.is_(None))
                .distinct()
            )
            .scalars()
            .all()
        )
        outcomes.append(
            DQCheckOutcome(
                domain="PRICES",
                check_name="db_ohlcv_entity_referential_integrity",
                severity="ERROR" if orphan_ohlcv else "INFO",
                status="FAIL" if orphan_ohlcv else "PASS",
                details={"orphan_entity_count": len(orphan_ohlcv)},
            )
        )

        suspicious_period_end = (
            session.execute(
                select(Filing).where(
                    Filing.filing_type.in_(("10-K", "10-K/A", "10-Q", "10-Q/A")),
                    Filing.reporting_period_end.is_not(None),
                )
            )
            .scalars()
            .all()
        )
        period_matches = [
            str(f.filing_id)
            for f in suspicious_period_end
            if f.reporting_period_end is not None and f.published_at_utc.date() == f.reporting_period_end
        ]
        outcomes.append(
            DQCheckOutcome(
                domain="FILINGS",
                check_name="db_filings_period_end_separation",
                severity="WARNING" if period_matches else "INFO",
                status="FAIL" if period_matches else "PASS",
                details={"matching_filing_ids": period_matches[:20], "count": len(period_matches)},
            )
        )

        checkpoints = session.execute(select(IngestionCheckpoint)).scalars().all()
        if checkpoints:
            failed_ckpts = [c for c in checkpoints if c.status == "FAILED"]
            blocked_ckpts = [c for c in checkpoints if c.status == "BLOCKED"]
            ckpt_status = "FAIL" if failed_ckpts else ("BLOCKED" if blocked_ckpts else "PASS")
            ckpt_severity = "ERROR" if failed_ckpts else ("WARNING" if blocked_ckpts else "INFO")
            outcomes.append(
                DQCheckOutcome(
                    domain="FILINGS",
                    check_name="db_ingestion_checkpoint_health",
                    severity=ckpt_severity,
                    status=ckpt_status,
                    details={
                        "total_checkpoints": len(checkpoints),
                        "ok": sum(1 for c in checkpoints if c.status == "OK"),
                        "partial": sum(1 for c in checkpoints if c.status == "PARTIAL"),
                        "blocked": len(blocked_ckpts),
                        "failed": len(failed_ckpts),
                    },
                )
            )

        if persist:
            for o in outcomes:
                session.add(
                    DataQualityAudit(
                        run_id=run_id,
                        checked_at_utc=checked_at,
                        entity_id=o.entity_id,
                        exchange=o.exchange,
                        domain=o.domain,
                        check_name=o.check_name,
                        severity=o.severity,
                        status=o.status,
                        details=o.details,
                        source_provider=o.source_provider,
                    )
                )

        return DQReport(
            run_id=run_id,
            checked_at_utc=checked_at,
            passed=sum(1 for o in outcomes if o.status == "PASS"),
            failed=sum(1 for o in outcomes if o.status == "FAIL"),
            blocked=sum(1 for o in outcomes if o.status == "BLOCKED"),
            outcomes=outcomes,
        )


def generate_ingestion_reports(
    session: Session,
    metrics: IngestionMetrics,
    output_dir: Path,
    structured_issues: Sequence[IngestionIssue] = (),
    universe_name: str = "SANDBOX_48_V1",
) -> tuple[Path, Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    generated_at = datetime.now(UTC)

    entity_ids_subq = (
        select(UniverseMembership.entity_id)
        .where(UniverseMembership.universe_name == universe_name)
        .distinct()
    )
    entities = (
        session.execute(
            select(Entity)
            .where(Entity.entity_id.in_(entity_ids_subq))
            .order_by(Entity.primary_country.asc(), Entity.source_record_id.asc())
        )
        .scalars()
        .all()
    )
    if not entities:
        entities = (
            session.execute(select(Entity).order_by(Entity.primary_country.asc(), Entity.source_record_id.asc()))
            .scalars()
            .all()
        )

    entity_ids = [e.entity_id for e in entities]
    ident_rows = (
        session.execute(
            select(SecurityIdentifier)
            .where(SecurityIdentifier.entity_id.in_(entity_ids))
            .order_by(SecurityIdentifier.valid_from.desc())
        )
        .scalars()
        .all()
        if entity_ids
        else []
    )
    primary_ident_by_entity: dict[UUID, SecurityIdentifier] = {}
    for ident in ident_rows:
        if ident.entity_id not in primary_ident_by_entity:
            primary_ident_by_entity[ident.entity_id] = ident

    filing_stats_rows = (
        session.execute(
            select(
                Filing.entity_id,
                Filing.source_provider,
                func.count(Filing.filing_id),
                func.min(Filing.published_at_utc),
                func.max(Filing.published_at_utc),
            )
            .where(Filing.entity_id.in_(entity_ids))
            .group_by(Filing.entity_id, Filing.source_provider)
        ).all()
        if entity_ids
        else []
    )

    price_stats_rows = (
        session.execute(
            select(
                EodPrice.entity_id,
                EodPrice.adjustment_method,
                EodPrice.is_missing,
                func.count(EodPrice.trade_date),
                func.min(EodPrice.trade_date),
                func.max(EodPrice.trade_date),
            )
            .where(EodPrice.entity_id.in_(entity_ids))
            .group_by(EodPrice.entity_id, EodPrice.adjustment_method, EodPrice.is_missing)
        ).all()
        if entity_ids
        else []
    )

    ca_counts = (
        dict(
            session.execute(
                select(CorporateAction.entity_id, func.count(CorporateAction.action_id))
                .where(CorporateAction.entity_id.in_(entity_ids))
                .group_by(CorporateAction.entity_id)
            ).all()
        )
        if entity_ids
        else {}
    )

    checkpoint_rows = (
        session.execute(
            select(IngestionCheckpoint)
            .where(IngestionCheckpoint.entity_id.in_(entity_ids))
            .order_by(IngestionCheckpoint.exchange.asc(), IngestionCheckpoint.source_provider.asc())
        )
        .scalars()
        .all()
        if entity_ids
        else []
    )
    checkpoints_by_entity: dict[UUID, list[IngestionCheckpoint]] = {}
    for ckpt in checkpoint_rows:
        checkpoints_by_entity.setdefault(ckpt.entity_id, []).append(ckpt)

    filings_by_entity_provider: dict[UUID, dict[str, int]] = {}
    filing_bounds: dict[UUID, tuple[datetime | None, datetime | None]] = {}
    for eid, provider, cnt, min_pub, max_pub in filing_stats_rows:
        filings_by_entity_provider.setdefault(eid, {})[provider] = int(cnt)
        prev_min, prev_max = filing_bounds.get(eid, (None, None))
        new_min = min_pub if prev_min is None or (min_pub is not None and min_pub < prev_min) else prev_min
        new_max = max_pub if prev_max is None or (max_pub is not None and max_pub > prev_max) else prev_max
        filing_bounds[eid] = (new_min, new_max)

    price_summary: dict[UUID, dict[str, Any]] = {}
    for eid, adj_method, is_missing, cnt, min_d, max_d in price_stats_rows:
        entry = price_summary.setdefault(
            eid,
            {
                "total": 0,
                "raw": 0,
                "adjusted": 0,
                "missing": 0,
                "min_date": None,
                "max_date": None,
            },
        )
        c_int = int(cnt)
        entry["total"] += c_int
        if is_missing:
            entry["missing"] += c_int
        else:
            if adj_method == "RAW_UNADJUSTED":
                entry["raw"] += c_int
            else:
                entry["adjusted"] += c_int
            if min_d is not None and (entry["min_date"] is None or min_d < entry["min_date"]):
                entry["min_date"] = min_d
            if max_d is not None and (entry["max_date"] is None or max_d > entry["max_date"]):
                entry["max_date"] = max_d

    dq_report = DataQualityVerifier().run_db_verification(session, persist=True)

    entity_reports: list[dict[str, Any]] = []
    market_summary: dict[str, dict[str, int]] = {}
    provider_summary: dict[str, dict[str, int]] = {}
    missing_ohlcv_summary: list[dict[str, Any]] = []

    for ent in entities:
        primary_ident = primary_ident_by_entity.get(ent.entity_id)
        ticker = primary_ident.ticker if primary_ident is not None and primary_ident.ticker else ent.source_record_id
        exchange = (
            primary_ident.exchange
            if primary_ident is not None
            else ("XNSE" if ent.primary_country == "IN" else "XNYS")
        )
        f_prov = filings_by_entity_provider.get(ent.entity_id, {})
        f_total = sum(f_prov.values())
        f_min, f_max = filing_bounds.get(ent.entity_id, (None, None))
        p_info = price_summary.get(
            ent.entity_id,
            {"total": 0, "raw": 0, "adjusted": 0, "missing": 0, "min_date": None, "max_date": None},
        )
        ca_total = int(ca_counts.get(ent.entity_id, 0))
        ent_ckpts = checkpoints_by_entity.get(ent.entity_id, [])

        m_bucket = market_summary.setdefault(
            ent.primary_country,
            {
                "entities_total": 0,
                "entities_with_filings": 0,
                "entities_with_prices": 0,
                "entities_with_corporate_actions": 0,
                "filings_total": 0,
                "ohlcv_bars_total": 0,
                "missing_bars_total": 0,
                "corporate_actions_total": 0,
            },
        )
        m_bucket["entities_total"] += 1
        if f_total > 0:
            m_bucket["entities_with_filings"] += 1
        if p_info["raw"] > 0 or p_info["adjusted"] > 0:
            m_bucket["entities_with_prices"] += 1
        if ca_total > 0:
            m_bucket["entities_with_corporate_actions"] += 1
        m_bucket["filings_total"] += f_total
        m_bucket["ohlcv_bars_total"] += p_info["total"]
        m_bucket["missing_bars_total"] += p_info["missing"]
        m_bucket["corporate_actions_total"] += ca_total

        if p_info["missing"] > 0:
            missing_ohlcv_summary.append(
                {
                    "entity_id": str(ent.entity_id),
                    "ticker": ticker,
                    "market": ent.primary_country,
                    "exchange": exchange,
                    "missing_bars_count": p_info["missing"],
                }
            )

        for ckpt in ent_ckpts:
            p_bucket = provider_summary.setdefault(
                ckpt.source_provider,
                {"ok": 0, "partial": 0, "blocked": 0, "failed": 0, "records_ingested": 0, "records_rejected": 0},
            )
            p_bucket[ckpt.status.lower()] += 1
            p_bucket["records_ingested"] += ckpt.records_ingested
            p_bucket["records_rejected"] += ckpt.records_rejected

        entity_reports.append(
            {
                "entity_id": str(ent.entity_id),
                "ticker": ticker,
                "legal_name": ent.legal_name,
                "market": ent.primary_country,
                "exchange": exchange,
                "status": ent.status,
                "cik": ent.cik,
                "isin": ent.isin,
                "filings_count": f_total,
                "filings_by_provider": f_prov,
                "earliest_filing_utc": f_min.isoformat() if f_min is not None else None,
                "latest_filing_utc": f_max.isoformat() if f_max is not None else None,
                "ohlcv_bars_count": p_info["total"],
                "raw_bars_count": p_info["raw"],
                "adjusted_bars_count": p_info["adjusted"],
                "missing_bars_count": p_info["missing"],
                "earliest_trade_date": p_info["min_date"].isoformat() if p_info["min_date"] is not None else None,
                "latest_trade_date": p_info["max_date"].isoformat() if p_info["max_date"] is not None else None,
                "corporate_actions_count": ca_total,
                "checkpoints": [
                    {
                        "source_provider": c.source_provider,
                        "data_domain": c.data_domain,
                        "status": c.status,
                        "failure_reason": c.failure_reason,
                        "records_ingested": c.records_ingested,
                        "records_rejected": c.records_rejected,
                        "last_source_date": c.last_source_date.isoformat() if c.last_source_date else None,
                    }
                    for c in ent_ckpts
                ],
            }
        )

    coverage_payload = {
        "generated_at_utc": generated_at.isoformat(),
        "universe_name": universe_name,
        "run_id": str(metrics.run_id),
        "metrics": metrics.model_dump(mode="json"),
        "market_summary": market_summary,
        "provider_summary": provider_summary,
        "dq_report": dq_report.model_dump(mode="json"),
        "entities": entity_reports,
    }

    failure_reason_counts: dict[str, int] = {reason: 0 for reason in VALID_FAILURE_REASONS}
    checkpoint_failures: list[dict[str, Any]] = []
    entity_lookup = {e.entity_id: e for e in entities}
    for ckpt in checkpoint_rows:
        if ckpt.failure_reason:
            failure_reason_counts[ckpt.failure_reason] = failure_reason_counts.get(ckpt.failure_reason, 0) + 1
        if ckpt.status != "OK" or ckpt.failure_reason is not None:
            ent_obj = entity_lookup.get(ckpt.entity_id)
            ident_obj = primary_ident_by_entity.get(ckpt.entity_id)
            checkpoint_failures.append(
                {
                    "entity_id": str(ckpt.entity_id),
                    "ticker": ident_obj.ticker if ident_obj else (ent_obj.source_record_id if ent_obj else None),
                    "market": ckpt.market,
                    "exchange": ckpt.exchange,
                    "entity_status": ent_obj.status if ent_obj else None,
                    "source_provider": ckpt.source_provider,
                    "data_domain": ckpt.data_domain,
                    "status": ckpt.status,
                    "failure_reason": ckpt.failure_reason,
                    "records_ingested": ckpt.records_ingested,
                    "records_rejected": ckpt.records_rejected,
                    "details": ckpt.details_json,
                }
            )

    issue_reason_counts: dict[str, int] = {reason: 0 for reason in VALID_FAILURE_REASONS}
    for issue in structured_issues:
        issue_reason_counts[issue.failure_reason] = issue_reason_counts.get(issue.failure_reason, 0) + 1

    failure_payload = {
        "generated_at_utc": generated_at.isoformat(),
        "universe_name": universe_name,
        "run_id": str(metrics.run_id),
        "checkpoint_failure_reason_counts": failure_reason_counts,
        "structured_issue_reason_counts": issue_reason_counts,
        "checkpoint_failures": checkpoint_failures,
        "missing_ohlcv_summary": missing_ohlcv_summary,
        "structured_issues": [issue.model_dump(mode="json") for issue in structured_issues],
    }

    coverage_path = output_dir / "coverage_report.json"
    failure_path = output_dir / "failure_report.json"
    coverage_path.write_text(json.dumps(coverage_payload, indent=2, default=str), encoding="utf-8")
    failure_path.write_text(json.dumps(failure_payload, indent=2, default=str), encoding="utf-8")
    return coverage_path, failure_path
