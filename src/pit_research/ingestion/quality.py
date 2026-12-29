from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from pit_research.db.models import DataQualityAudit, Entity, EodPrice, ExchangeCalendar, Filing
from pit_research.ingestion.base import IngestedFiling, IngestedOhlcvBar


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
