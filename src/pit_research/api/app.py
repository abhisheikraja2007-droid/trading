from datetime import UTC, date, datetime, timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from sqlalchemy import desc, select, text

from pit_research.api.dashboard import DASHBOARD_HTML
from pit_research.db.engine import get_engine, session_scope
from pit_research.db.models import (
    DataQualityAudit,
    EntityMetadataHistory,
    EventStudyRun,
    Filing,
    SecurityIdentifier,
    UniverseMembership,
)
from pit_research.db.temporal import ensure_utc, is_valid_at
from pit_research.event_study import EventInput, EventStudyCalculator, EventStudyConfig, EventStudyResult, PricePoint
from pit_research.event_study.service import EventStudyService
from pit_research.universe.seeder import SANDBOX_UNIVERSE_NAME, build_sandbox_universe_spec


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
        as_of: Annotated[datetime | None, Query()] = None,
        market: Annotated[str | None, Query()] = None,
        universe_name: Annotated[str, Query()] = SANDBOX_UNIVERSE_NAME,
    ) -> dict[str, Any]:
        query_ts = ensure_utc(as_of or datetime.now(UTC))
        if _check_db_connected():
            with session_scope() as session:
                memberships = (
                    session.execute(select(UniverseMembership).where(UniverseMembership.universe_name == universe_name))
                    .scalars()
                    .all()
                )
                if memberships:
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
                            session.execute(
                                select(SecurityIdentifier).where(SecurityIdentifier.entity_id == mem.entity_id)
                            )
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

        spec = build_sandbox_universe_spec(universe_name)
        members_out: list[dict[str, Any]] = []
        for spec_mem in spec.memberships:
            if market and spec_mem.market != market:
                continue
            if not is_valid_at(spec_mem.valid_from, spec_mem.valid_to, query_ts):
                continue
            spec_meta = next(
                (
                    m
                    for m in spec.metadata_history
                    if m.entity_id == spec_mem.entity_id and is_valid_at(m.valid_from, m.valid_to, query_ts)
                ),
                None,
            )
            spec_ident = next(
                (
                    i
                    for i in spec.identifiers
                    if i.entity_id == spec_mem.entity_id and is_valid_at(i.valid_from, i.valid_to, query_ts)
                ),
                None,
            )
            members_out.append(
                {
                    "entity_id": str(spec_mem.entity_id),
                    "market": spec_mem.market,
                    "membership_status": spec_mem.membership_status,
                    "symbol": spec_ident.ticker if spec_ident and spec_ident.ticker else "DELISTED",
                    "legal_name": spec_meta.legal_name if spec_meta else "UNKNOWN",
                    "listing_status": spec_meta.listing_status if spec_meta else "UNKNOWN",
                    "exchange": spec_meta.primary_exchange if spec_meta else "UNKNOWN",
                }
            )
        return {"source": "sandbox_spec", "as_of_utc": query_ts.isoformat(), "members": members_out}

    @application.get("/api/filings")
    def list_filings(limit: Annotated[int, Query(ge=1, le=500)] = 50) -> list[dict[str, Any]]:
        if not _check_db_connected():
            return []
        with session_scope() as session:
            rows = session.execute(select(Filing).order_by(desc(Filing.published_at_utc)).limit(limit)).scalars().all()
            return [
                {
                    "filing_id": str(f.filing_id),
                    "entity_id": str(f.entity_id),
                    "market": f.market,
                    "exchange": f.exchange,
                    "filing_type": f.filing_type,
                    "headline": f.headline,
                    "published_at_utc": f.published_at_utc.isoformat(),
                    "next_exec_session_open_utc": f.next_exec_session_open_utc.isoformat(),
                    "source_provider": f.source_provider,
                    "source_record_id": f.source_record_id,
                }
                for f in rows
            ]

    @application.get("/api/dq/audits")
    def list_dq_audits(limit: Annotated[int, Query(ge=1, le=500)] = 50) -> list[dict[str, Any]]:
        if not _check_db_connected():
            return []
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
            return []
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

    @application.get("/api/event-studies/sandbox-demo")
    def get_sandbox_demo_study() -> dict[str, Any]:
        ev_date = date(2025, 2, 3)
        trading_days: list[date] = []
        cur = ev_date - timedelta(days=180)
        while len(trading_days) < 150:
            if cur.weekday() < 5:
                trading_days.append(cur)
            cur += timedelta(days=1)
        if ev_date not in trading_days:
            trading_days.append(ev_date)
            trading_days.sort()
        ev_idx = trading_days.index(ev_date)

        bench_prices: list[PricePoint] = []
        b_px = 100.0
        for idx, d in enumerate(trading_days):
            b_ret = 0.002 if idx % 2 == 0 else -0.001
            b_close = b_px * (1.0 + b_ret)
            bench_prices.append(PricePoint(trade_date=d, open=b_px, close=b_close))
            b_px = b_close

        events: list[EventInput] = []
        for sym, shock in [("SYNTH_US_1", 0.032), ("SYNTH_US_2", 0.045), ("SYNTH_US_3", 0.018)]:
            s_prices: list[PricePoint] = []
            s_px = 100.0
            for idx, d in enumerate(trading_days):
                rel = idx - ev_idx
                b_ret = 0.002 if idx % 2 == 0 else -0.001
                extra = shock if rel == 0 else (0.004 if rel in (1, 2) else 0.0)
                s_ret = 0.0004 + 1.15 * b_ret + extra
                s_close = s_px * (1.0 + s_ret)
                s_prices.append(PricePoint(trade_date=d, open=s_px, close=s_close))
                s_px = s_close
            events.append(
                EventInput(
                    filing_id=uuid4(),
                    entity_id=uuid4(),
                    symbol=sym,
                    exchange="XNYS",
                    filing_type="8-K",
                    published_at_utc=datetime(2025, 2, 3, 12, 0, tzinfo=UTC),
                    next_exec_session_open_utc=datetime(2025, 2, 3, 14, 30, tzinfo=UTC),
                    event_date=ev_date,
                    stock_prices=s_prices,
                    benchmark_prices=bench_prices,
                )
            )

        cfg = EventStudyConfig(
            name="Isolated Sandbox Synthetic Fixture",
            market="US",
            benchmark_entity_id=uuid4(),
            model_type="MARKET_MODEL",
            return_type="SIMPLE",
            estimation_start=-90,
            estimation_end=-11,
            event_start=-5,
            event_end=5,
            min_estimation_obs=40,
        )
        res: EventStudyResult = EventStudyCalculator().run(cfg, events)
        return res.model_dump(mode="json")

    @application.get("/api/event-studies/{run_id}")
    def get_event_study_detail(run_id: UUID) -> dict[str, Any]:
        if not _check_db_connected():
            raise HTTPException(status_code=503, detail="Database unavailable")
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
            raise HTTPException(status_code=503, detail="Database unavailable")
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

    return application


app = create_app()
