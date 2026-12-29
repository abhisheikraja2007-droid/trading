from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import typer
import uvicorn
from alembic import command
from alembic.config import Config
from sqlalchemy import select

from pit_research.calendars import ExchangeCalendarService
from pit_research.config import get_settings
from pit_research.db.engine import session_scope
from pit_research.db.models import Entity, SecurityIdentifier
from pit_research.db.repositories import (
    record_dq_audits,
    upsert_corporate_actions,
    upsert_filing,
    upsert_ohlcv_batch,
)
from pit_research.event_study import EventStudyConfig
from pit_research.event_study.service import EventStudyService
from pit_research.ingestion import (
    DataQualityVerifier,
    IndiaMarketWorker,
    RawPayloadStore,
    SecEdgarWorker,
    YahooFinancePriceProvider,
)
from pit_research.universe import (
    DEFAULT_UNIVERSE_NAME,
    SANDBOX_48_UNIVERSE_NAME,
    discover_sandbox_universe_48,
    generate_universe_reports,
    load_universe_bundle,
    seed_live_universe,
    validate_bundle,
    validate_universe_in_db,
)

app = typer.Typer(help="Point-in-Time Financial Data Foundation & Event Study CLI")


@app.command("db-migrate")
def db_migrate(revision: str = "head") -> None:
    alembic_cfg = Config("alembic.ini")
    command.upgrade(alembic_cfg, revision)
    typer.echo(f"Migrated database to {revision}.")


@app.command("sync-calendars")
def sync_calendars(
    start_date: str = "2020-01-01",
    end_date: str = "2026-12-31",
) -> None:
    from datetime import date

    s_date = date.fromisoformat(start_date)
    e_date = date.fromisoformat(end_date)
    cal = ExchangeCalendarService()
    with session_scope() as session:
        total = 0
        for exch in ("XNYS", "XNAS", "XNSE", "XBOM"):
            total += cal.sync_to_db(session, exch, s_date, e_date)
    typer.echo(f"Synchronized {total} exchange calendar rows.")


@app.command("seed-universe")
def seed_universe(universe_name: str = DEFAULT_UNIVERSE_NAME) -> None:
    with session_scope() as session:
        counts = seed_live_universe(session, universe_name=universe_name)
    typer.echo(f"Seeded live internet universe {universe_name}: {counts}")


@app.command("seed-sandbox-48")
def seed_sandbox_48(
    universe_name: str = SANDBOX_48_UNIVERSE_NAME,
    report_dir: str = "reports/universe",
) -> None:
    from pathlib import Path

    settings = get_settings()
    logs = [f"[{datetime.now(UTC).isoformat()}] CLI seed-sandbox-48 started for {universe_name}"]
    bundle = discover_sandbox_universe_48(
        universe_name=universe_name,
        raw_payload_dir=settings.raw_payload_dir,
        sec_user_agent=settings.sec_user_agent,
    )
    pre_report = validate_bundle(bundle)
    if not pre_report.passed:
        generate_universe_reports(bundle, pre_report, Path(report_dir), logs)
        typer.echo(pre_report.model_dump_json(indent=2))
        raise typer.Exit(code=1)
    with session_scope() as session:
        counts = load_universe_bundle(session, bundle, processing_version=settings.processing_version)
    with session_scope() as session:
        db_report = validate_universe_in_db(session, universe_name)
    logs.append(f"[{datetime.now(UTC).isoformat()}] Counts={counts} Passed={db_report.passed}")
    generate_universe_reports(bundle, db_report, Path(report_dir), logs)
    typer.echo(db_report.model_dump_json(indent=2))
    if not db_report.passed:
        raise typer.Exit(code=1)


@app.command("validate-universe")
def validate_universe(universe_name: str = SANDBOX_48_UNIVERSE_NAME) -> None:
    with session_scope() as session:
        report = validate_universe_in_db(session, universe_name)
    typer.echo(report.model_dump_json(indent=2))
    if not report.passed:
        raise typer.Exit(code=1)


@app.command("ingest-us")
def ingest_us(lookback_days: int = 730) -> None:
    settings = get_settings()
    store = RawPayloadStore(settings.raw_payload_dir)
    price_provider = YahooFinancePriceProvider(store, processing_version=settings.processing_version)
    edgar = SecEdgarWorker(
        user_agent=settings.sec_user_agent,
        payload_store=store,
        rate_limit_rps=settings.sec_rate_limit_rps,
        timeout_seconds=settings.http_timeout_seconds,
        processing_version=settings.processing_version,
    )
    end_d = datetime.now(UTC).date()
    start_d = end_d - timedelta(days=lookback_days)

    with session_scope() as session:
        us_entities = session.execute(select(Entity).where(Entity.primary_country == "US")).scalars().all()
        for ent in us_entities:
            ident = (
                session.execute(
                    select(SecurityIdentifier)
                    .where(SecurityIdentifier.entity_id == ent.entity_id)
                    .order_by(SecurityIdentifier.valid_from.desc())
                )
                .scalars()
                .first()
            )
            if ident is None or not ident.ticker:
                continue
            bars, actions, issues = price_provider.fetch_daily_history(
                entity_id=ent.entity_id,
                symbol=ident.ticker,
                exchange=ident.exchange,
                currency="USD",
                start_date=start_d,
                end_date=end_d,
            )
            upsert_ohlcv_batch(session, [b.model_dump() for b in bars])
            upsert_corporate_actions(session, [a.model_dump() for a in actions])
            if ent.cik and ent.entity_type == "EQUITY":
                filings, res = edgar.fetch_company_filings(
                    entity_id=ent.entity_id,
                    cik=ent.cik,
                    exchange=ident.exchange,
                    since_date=start_d,
                )
                for f in filings:
                    upsert_filing(session, f.model_dump())
                typer.echo(f"{ident.ticker}: bars={len(bars)}, filings={len(filings)}, status={res.status}")
            else:
                typer.echo(f"{ident.ticker}: bars={len(bars)}, issues={len(issues)}")


@app.command("ingest-in")
def ingest_in(lookback_days: int = 730) -> None:
    settings = get_settings()
    store = RawPayloadStore(settings.raw_payload_dir)
    price_provider = YahooFinancePriceProvider(store, processing_version=settings.processing_version)
    worker = IndiaMarketWorker(
        payload_store=store,
        price_provider=price_provider,
        timeout_seconds=settings.http_timeout_seconds,
        processing_version=settings.processing_version,
    )
    end_d = datetime.now(UTC).date()
    start_d = end_d - timedelta(days=lookback_days)
    run_id = uuid4()

    with session_scope() as session:
        in_entities = session.execute(select(Entity).where(Entity.primary_country == "IN")).scalars().all()
        for ent in in_entities:
            idents = (
                session.execute(select(SecurityIdentifier).where(SecurityIdentifier.entity_id == ent.entity_id))
                .scalars()
                .all()
            )
            nse_id = next((i for i in idents if i.exchange == "XNSE"), None)
            bse_id = next((i for i in idents if i.exchange == "XBOM"), None)
            if nse_id is not None and nse_id.ticker:
                yf_symbol = nse_id.ticker if nse_id.ticker.startswith("^") else f"{nse_id.ticker}.NS"
                bars, actions, res = worker.fetch_yahoo_ohlcv_fallback(
                    entity_id=ent.entity_id,
                    yahoo_symbol=yf_symbol,
                    exchange="XNSE",
                    start_date=start_d,
                    end_date=end_d,
                )
                upsert_ohlcv_batch(session, [b.model_dump() for b in bars])
                upsert_corporate_actions(session, [a.model_dump() for a in actions])
                typer.echo(f"{yf_symbol}: bars={len(bars)}, actions={len(actions)}, status={res.status}")
            if bse_id is not None and bse_id.ticker:
                filings, ann_res = worker.fetch_bse_announcements(
                    entity_id=ent.entity_id,
                    scrip_code=bse_id.ticker,
                    start_date=start_d,
                    end_date=end_d,
                )
                for f in filings:
                    upsert_filing(session, f.model_dump())
                if ann_res.status in ("BLOCKED", "FAILED"):
                    record_dq_audits(
                        session,
                        [
                            {
                                "run_id": run_id,
                                "checked_at_utc": datetime.now(UTC),
                                "entity_id": ent.entity_id,
                                "exchange": "XBOM",
                                "domain": "FILINGS",
                                "check_name": "bse_corporate_announcements_fetch",
                                "severity": "WARNING",
                                "status": ann_res.status,
                                "details": {"scrip_code": bse_id.ticker, "issues": ann_res.issues},
                                "source_provider": "bse_india",
                            }
                        ],
                    )
                typer.echo(f"BSE:{bse_id.ticker}: filings={len(filings)}, status={ann_res.status}")


@app.command("verify-dq")
def verify_dq() -> None:
    with session_scope() as session:
        report = DataQualityVerifier().run_db_verification(session, persist=True)
    typer.echo(f"DQ run {report.run_id}: passed={report.passed}, failed={report.failed}, blocked={report.blocked}")


@app.command("sync-live")
def sync_live(lookback_days: int = 730) -> None:
    seed_universe()
    ingest_us(lookback_days=lookback_days)
    ingest_in(lookback_days=lookback_days)
    verify_dq()


@app.command("run-event-study")
def run_event_study(
    name: str,
    market: str,
    benchmark_entity_id: str,
) -> None:
    cfg = EventStudyConfig(
        name=name,
        market=market,  # type: ignore[arg-type]
        benchmark_entity_id=UUID(benchmark_entity_id),
    )
    with session_scope() as session:
        result = EventStudyService().execute_and_persist(session, cfg)
    typer.echo(f"Event study {result.run_id}: valid={result.n_events_valid}, skipped={len(result.skipped_events)}")


@app.command("serve")
def serve() -> None:
    settings = get_settings()
    uvicorn.run("pit_research.api.app:app", host=settings.api_host, port=settings.api_port, reload=False)
