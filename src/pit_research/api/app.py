from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from sqlalchemy import desc, select, text

from pit_research.api.analytics_service import (
    AnalyticsQuery,
    build_event_study_analytics,
    get_event_study_event_detail,
)
from pit_research.api.dashboard import DASHBOARD_HTML
from pit_research.api.phase2_service import (
    ForensicQuery,
    MacroExposureQuery,
    build_entity_research_profile,
    build_forensics_payload,
    build_macro_exposure_payload,
    build_phase2_overview,
    build_predictive_payload,
    get_forensic_flag_detail,
    list_research_entities_payload,
)
from pit_research.db.engine import get_engine, session_scope
from pit_research.db.models import (
    DataQualityAudit,
    EntityMetadataHistory,
    EventStudyResultRecord,
    EventStudyRun,
    Filing,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.db.temporal import ensure_utc, is_valid_at
from pit_research.event_study import EventStudyConfig
from pit_research.event_study.service import EventStudyService
from pit_research.universe.seeder import DEFAULT_UNIVERSE_NAME


class RunEventStudyRequest(BaseModel):
    name: str
    market: str
    benchmark_entity_id: UUID
    model_type: str = "MARKET_MODEL"
    return_type: str = "SIMPLE"
    estimation_start: int = -250
    estimation_end: int = -21
    event_start: int = -5
    event_end: int = 5
    min_estimation_obs: int = 60
    filing_types: list[str] | None = None


def _check_db_connected() -> bool:
    try:
        engine = get_engine()
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False


def create_app() -> FastAPI:
    application = FastAPI(
        title="PiT Financial Research & Event Study Engine",
        version="0.1.0",
    )
    application.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["*"],
    )

    @application.get("/", response_class=HTMLResponse)
    def dashboard() -> str:
        return DASHBOARD_HTML

    @application.get("/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "database_connected": _check_db_connected(),
            "timestamp_utc": datetime.now(UTC).isoformat(),
        }

    @application.get("/api/universe")
    def get_universe_as_of(
        as_of: datetime | None = Query(default=None),  # noqa: B008
        market: str | None = Query(default=None),
        universe_name: str = Query(default=DEFAULT_UNIVERSE_NAME),
    ) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        query_ts = ensure_utc(as_of or datetime.now(UTC))
        with session_scope() as session:
            memberships = (
                session.execute(select(UniverseMembership).where(UniverseMembership.universe_name == universe_name))
                .scalars()
                .all()
            )
            out: list[dict[str, Any]] = []
            for mem in memberships:
                if market and mem.market != market:
                    continue
                if not is_valid_at(mem.valid_from, mem.valid_to, query_ts):
                    continue
                meta = (
                    session.execute(
                        select(EntityMetadataHistory).where(EntityMetadataHistory.entity_id == mem.entity_id)
                    )
                    .scalars()
                    .all()
                )
                active_meta = next(
                    (m for m in meta if is_valid_at(m.valid_from, m.valid_to, query_ts)),
                    None,
                )
                idents = (
                    session.execute(select(SecurityIdentifier).where(SecurityIdentifier.entity_id == mem.entity_id))
                    .scalars()
                    .all()
                )
                active_ident = next(
                    (i for i in idents if is_valid_at(i.valid_from, i.valid_to, query_ts)),
                    None,
                )
                out.append(
                    {
                        "entity_id": str(mem.entity_id),
                        "market": mem.market,
                        "membership_status": mem.membership_status,
                        "symbol": active_ident.ticker if active_ident and active_ident.ticker else "DELISTED",
                        "legal_name": active_meta.legal_name if active_meta else "UNKNOWN",
                        "listing_status": active_meta.listing_status if active_meta else "UNKNOWN",
                        "exchange": active_meta.primary_exchange if active_meta else "UNKNOWN",
                    }
                )
            return {"source": "mariadb", "as_of_utc": query_ts.isoformat(), "members": out}

    @application.get("/api/filings")
    def list_filings(limit: int = Query(default=50, ge=1, le=500)) -> list[dict[str, Any]]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            rows = session.execute(select(Filing).order_by(desc(Filing.published_at_utc)).limit(limit)).scalars().all()
            return [
                {
                    "filing_id": str(f.filing_id),
                    "entity_id": str(f.entity_id),
                    "market": f.market,
                    "exchange": f.exchange,
                    "filing_type": f.filing_type,
                    "accession_number": f.accession_number,
                    "headline": f.headline,
                    "published_at_utc": f.published_at_utc.isoformat(),
                    "next_exec_session_open_utc": f.next_exec_session_open_utc.isoformat(),
                    "calendar_version": f.calendar_version,
                    "source_provider": f.source_provider,
                    "source_record_id": f.source_record_id,
                }
                for f in rows
            ]

    @application.get("/api/dq/audits")
    def list_dq_audits(limit: int = Query(default=50, ge=1, le=500)) -> list[dict[str, Any]]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            rows = (
                session.execute(select(DataQualityAudit).order_by(desc(DataQualityAudit.checked_at_utc)).limit(limit))
                .scalars()
                .all()
            )
            return [
                {
                    "audit_id": str(a.audit_id),
                    "run_id": str(a.run_id),
                    "checked_at_utc": a.checked_at_utc.isoformat(),
                    "domain": a.domain,
                    "check_name": a.check_name,
                    "severity": a.severity,
                    "status": a.status,
                    "details": a.details,
                }
                for a in rows
            ]

    @application.get("/api/event-studies")
    def list_event_studies() -> list[dict[str, Any]]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            rows = (
                session.execute(select(EventStudyRun).order_by(desc(EventStudyRun.created_at_utc)).limit(50))
                .scalars()
                .all()
            )
            return [
                {
                    "run_id": str(r.run_id),
                    "name": r.name,
                    "market": r.market,
                    "model_type": r.model_type,
                    "return_type": r.return_type,
                    "created_at_utc": r.created_at_utc.isoformat(),
                    "status": r.status,
                }
                for r in rows
            ]

    @application.get("/api/event-studies/horizon-results")
    def list_horizon_results(
        horizon_days: int | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> list[dict[str, Any]]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            stmt = (
                select(EventStudyResultRecord)
                .order_by(desc(EventStudyResultRecord.event_anchor_utc))
                .limit(limit)
            )
            if horizon_days is not None:
                stmt = stmt.where(EventStudyResultRecord.horizon_days == horizon_days)
            rows = session.execute(stmt).scalars().all()
            return [
                {
                    "result_id": str(r.result_id),
                    "event_id": str(r.event_id),
                    "entity_id": str(r.entity_id),
                    "exchange": r.exchange,
                    "event_anchor_utc": r.event_anchor_utc.isoformat(),
                    "benchmark_id": r.benchmark_id,
                    "sector_benchmark_id": r.sector_benchmark_id,
                    "horizon_days": r.horizon_days,
                    "market_adjusted_ar": float(r.market_adjusted_ar) if r.market_adjusted_ar is not None else None,
                    "sector_adjusted_ar": float(r.sector_adjusted_ar) if r.sector_adjusted_ar is not None else None,
                    "market_car": float(r.market_car) if r.market_car is not None else None,
                    "sector_car": float(r.sector_car) if r.sector_car is not None else None,
                    "market_bhar": float(r.market_bhar) if r.market_bhar is not None else None,
                    "sector_bhar": float(r.sector_bhar) if r.sector_bhar is not None else None,
                    "delisted_in_window": r.delisted_in_window,
                    "result_status": r.result_status,
                    "calculation_version": r.calculation_version,
                }
                for r in rows
            ]

    @application.get("/api/event-studies/analytics")
    def get_horizon_analytics(
        market: Literal["ALL", "US", "IN"] = Query(default="ALL"),
        cohort: Literal["ALL", "ACTIVE", "DISTRESSED"] = Query(default="ALL"),
        filing_type: str | None = Query(default=None),
        search: str | None = Query(default=None),
        status: str | None = Query(default=None),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=25, ge=1, le=100),
    ) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            return build_event_study_analytics(
                session,
                AnalyticsQuery(
                    market=market,
                    cohort=cohort,
                    filing_type=filing_type,
                    search=search,
                    result_status=status,
                    page=page,
                    page_size=page_size,
                ),
            )

    @application.get("/api/event-studies/events/{event_id}")
    def get_horizon_event_detail(event_id: UUID) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            detail = get_event_study_event_detail(session, event_id)
            if detail is None:
                raise HTTPException(status_code=404, detail="Event study event not found")
            return detail

    @application.get("/api/event-studies/{run_id}")
    def get_event_study_detail(run_id: UUID) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            row = session.execute(select(EventStudyRun).where(EventStudyRun.run_id == run_id)).scalar_one_or_none()
            if row is None:
                raise HTTPException(status_code=404, detail="Event study run not found")
            return {
                "run_id": str(row.run_id),
                "name": row.name,
                "market": row.market,
                "model_type": row.model_type,
                "return_type": row.return_type,
                "summary_stats": row.summary_stats.get("summary", {}),
                "daily_aggregates": row.summary_stats.get("daily_aggregates", []),
                "skipped_events": row.summary_stats.get("skipped_events", []),
            }

    @application.post("/api/event-studies/run")
    def trigger_event_study(req: RunEventStudyRequest) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        cfg = EventStudyConfig(
            name=req.name,
            market=req.market,  # type: ignore[arg-type]
            benchmark_entity_id=req.benchmark_entity_id,
            model_type=req.model_type,  # type: ignore[arg-type]
            return_type=req.return_type,  # type: ignore[arg-type]
            estimation_start=req.estimation_start,
            estimation_end=req.estimation_end,
            event_start=req.event_start,
            event_end=req.event_end,
            min_estimation_obs=req.min_estimation_obs,
        )
        with session_scope() as session:
            result = EventStudyService().execute_and_persist(session, cfg, filing_types=req.filing_types)
            return result.model_dump(mode="json")

    @application.get("/api/phase2/overview")
    def get_phase2_overview() -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            return build_phase2_overview(session)

    @application.get("/api/phase2/forensics")
    def get_phase2_forensics(
        market: Literal["ALL", "US", "IN"] = Query(default="ALL"),
        category: str | None = Query(default=None),
        severity: str | None = Query(default=None),
        detection_status: str | None = Query(default=None),
        entity_id: UUID | None = None,
        flag_type: str | None = Query(default=None),
        search: str | None = Query(default=None),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=25, ge=1, le=100),
    ) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            return build_forensics_payload(
                session,
                ForensicQuery(
                    market=market,
                    category=category,
                    severity=severity,
                    detection_status=detection_status,
                    entity_id=entity_id,
                    flag_type=flag_type,
                    search=search,
                    page=page,
                    page_size=page_size,
                ),
            )

    @application.get("/api/phase2/forensics/{flag_id}")
    def get_phase2_forensic_detail(flag_id: UUID) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            detail = get_forensic_flag_detail(session, flag_id)
            if detail is None:
                raise HTTPException(status_code=404, detail="Forensic flag not found")
            return detail

    @application.get("/api/phase2/macro")
    def get_phase2_macro(
        market: Literal["ALL", "US", "IN"] = "ALL",
        factor_id: str | None = None,
        entity_id: UUID | None = None,
        window_sessions: int | None = None,
        significant_only: bool = False,
        search: str | None = None,
        as_of: datetime | None = None,
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=40, ge=1, le=200),
    ) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        as_of_utc = ensure_utc(as_of) if as_of is not None else None
        with session_scope() as session:
            return build_macro_exposure_payload(
                session,
                MacroExposureQuery(
                    market=market,
                    factor_id=factor_id,
                    entity_id=entity_id,
                    window_sessions=window_sessions,
                    significant_only=significant_only,
                    search=search,
                    page=page,
                    page_size=page_size,
                ),
                as_of_utc=as_of_utc,
            )

    @application.get("/api/phase2/predictive")
    def get_phase2_predictive(run_id: UUID | None = None) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            return build_predictive_payload(session, run_id=run_id)

    @application.get("/api/phase2/entities")
    def get_phase2_entities(
        market: Literal["ALL", "US", "IN"] = Query(default="ALL"),
        search: str | None = Query(default=None),
    ) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            return list_research_entities_payload(session, market=market, search=search)

    @application.get("/api/phase2/entities/{entity_id}")
    def get_phase2_entity_profile(entity_id: UUID) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="MariaDB database unavailable")
        with session_scope() as session:
            profile = build_entity_research_profile(session, entity_id)
            if profile is None:
                raise HTTPException(status_code=404, detail="Entity not found")
            return profile

    return application


app = create_app()
